package tables

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gocql/gocql"
	"go.uber.org/zap"
)

// ringRefreshInterval bounds how stale the replica table may be after a topology change
const ringRefreshInterval = 30 * time.Second

// murmur3Token hashes a serialized partition key the way the Murmur3Partitioner does, including its
// sign-extended tail bytes.
func murmur3Token(data []byte) int64 {
	const (
		c1 = uint64(0x87c37b91114253d5)
		c2 = uint64(0x4cf5ad432745937f)
	)

	var h1, h2 uint64
	blocks := len(data) / 16
	for i := range blocks {
		k1 := binary.LittleEndian.Uint64(data[i*16:])
		k2 := binary.LittleEndian.Uint64(data[i*16+8:])

		k1 *= c1
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2
		h1 ^= k1
		h1 = bits.RotateLeft64(h1, 27)
		h1 += h2
		h1 = h1*5 + 0x52dce729

		k2 *= c2
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1
		h2 ^= k2
		h2 = bits.RotateLeft64(h2, 31)
		h2 += h1
		h2 = h2*5 + 0x38495ab5
	}

	tail := data[blocks*16:]
	var k1, k2 uint64
	for i := len(tail) - 1; i >= 8; i-- {
		k2 ^= signExtend(tail[i]) << (uint(i-8) * 8)
	}
	if len(tail) > 8 {
		k2 *= c2
		k2 = bits.RotateLeft64(k2, 33)
		k2 *= c1
		h2 ^= k2
	}
	for i := min(len(tail), 8) - 1; i >= 0; i-- {
		k1 ^= signExtend(tail[i]) << (uint(i) * 8)
	}
	if len(tail) > 0 {
		k1 *= c1
		k1 = bits.RotateLeft64(k1, 31)
		k1 *= c2
		h1 ^= k1
	}

	h1 ^= uint64(len(data))
	h2 ^= uint64(len(data))
	h1 += h2
	h2 += h1
	h1 = fmix64(h1)
	h2 = fmix64(h2)
	h1 += h2

	// Reinterpret as two's complement; the partitioner maps the minimum value to the maximum
	token := int64(h1 & math.MaxInt64)
	if h1 > math.MaxInt64 {
		token += math.MinInt64
	}
	if token == math.MinInt64 {
		return math.MaxInt64
	}
	return token
}

// signExtend widens a byte as a signed value, matching the partitioner's tail handling
func signExtend(b byte) uint64 {
	if b >= 0x80 {
		return uint64(b) | 0xffffffffffffff00
	}
	return uint64(b)
}

func fmix64(n uint64) uint64 {
	n ^= n >> 33
	n *= 0xff51afd7ed558ccd
	n ^= n >> 33
	n *= 0xc4ceb9fe1a85ec53
	n ^= n >> 33
	return n
}

// ringHost is the part of a cluster node the replica table needs
type ringHost struct {
	id     string
	rack   string
	up     bool
	tokens []int64
}

// ringTable maps every token range to the nodes holding its replicas
type ringTable struct {
	tokens   []int64
	replicas [][]int32
	hosts    []ringHost
	racks    []string
}

// buildRingTable places replicas the way NetworkTopologyStrategy does within one datacenter: walking
// the ring, taking one node per unseen rack first and reusing racks only once every rack is covered.
func buildRingTable(hosts []ringHost, replicationFactor int) *ringTable {
	type vnode struct {
		token int64
		host  int32
	}

	var vnodes []vnode
	rackSet := map[string]struct{}{}
	for i, host := range hosts {
		rackSet[host.rack] = struct{}{}
		for _, token := range host.tokens {
			vnodes = append(vnodes, vnode{token: token, host: int32(i)})
		}
	}
	if len(vnodes) == 0 || replicationFactor <= 0 {
		return nil
	}
	slices.SortFunc(vnodes, func(a, b vnode) int {
		switch {
		case a.token < b.token:
			return -1
		case a.token > b.token:
			return 1
		default:
			return int(a.host) - int(b.host)
		}
	})

	replicationFactor = min(replicationFactor, len(hosts))
	table := &ringTable{
		tokens:   make([]int64, len(vnodes)),
		replicas: make([][]int32, len(vnodes)),
		hosts:    hosts,
		racks:    slices.Sorted(maps.Keys(rackSet)),
	}

	flat := make([]int32, 0, len(vnodes)*replicationFactor)
	for i := range vnodes {
		table.tokens[i] = vnodes[i].token

		start := len(flat)
		seenRacks := make(map[string]struct{}, len(table.racks))
		var skipped []int32
		for step := 0; step < len(vnodes) && len(flat)-start < replicationFactor; step++ {
			host := vnodes[(i+step)%len(vnodes)].host
			if slices.Contains(flat[start:], host) || slices.Contains(skipped, host) {
				continue
			}
			rack := hosts[host].rack
			if _, seen := seenRacks[rack]; seen && len(seenRacks) < len(table.racks) {
				skipped = append(skipped, host)
				continue
			}
			seenRacks[rack] = struct{}{}
			flat = append(flat, host)
			if len(seenRacks) == len(table.racks) {
				for _, held := range skipped {
					if len(flat)-start == replicationFactor {
						break
					}
					flat = append(flat, held)
				}
				skipped = nil
			}
		}
		table.replicas[i] = flat[start:len(flat):len(flat)]
	}

	return table
}

// replicaFor returns the ID of a live replica for the token, preferring the given rack so one call's
// rows collapse onto as few nodes as possible. It returns "" when no replica is up.
func (r *ringTable) replicaFor(token int64, rack string) string {
	idx := sort.Search(len(r.tokens), func(i int) bool { return r.tokens[i] >= token })
	if idx == len(r.tokens) {
		idx = 0
	}

	fallback := ""
	for _, host := range r.replicas[idx] {
		info := &r.hosts[host]
		if !info.up {
			continue
		}
		if info.rack == rack {
			return info.id
		}
		if fallback == "" {
			fallback = info.id
		}
	}
	return fallback
}

// nodeRouter keeps a replica table for one keyspace current
type nodeRouter struct {
	keyspace string
	table    atomic.Pointer[ringTable]
	checked  atomic.Int64
	build    sync.Mutex
	calls    atomic.Uint32
}

// current returns the replica table, rebuilding it when stale. It returns nil when the keyspace cannot
// be routed client-side, in which case callers send unrouted batches.
func (n *nodeRouter) current(session *gocql.Session, logger *zap.Logger) *ringTable {
	now := time.Now().UnixNano()
	last := n.checked.Load()
	if last != 0 && now-last < int64(ringRefreshInterval) {
		return n.table.Load()
	}
	if !n.build.TryLock() {
		return n.table.Load()
	}
	defer n.build.Unlock()

	table, errLoad := loadRingTable(session, n.keyspace)
	if errLoad != nil {
		logger.Debug("batches will not be routed by node", zap.Error(errLoad))
	}
	n.table.Store(table)
	n.checked.Store(now)
	return table
}

// nextRack rotates the preferred rack so coordination spreads evenly across racks
func (n *nodeRouter) nextRack(table *ringTable) string {
	if len(table.racks) == 0 {
		return ""
	}
	return table.racks[int(n.calls.Add(1))%len(table.racks)]
}

// loadRingTable reads the cluster layout for a keyspace. Only vnode keyspaces replicated to a single
// datacenter by NetworkTopologyStrategy are supported.
func loadRingTable(session *gocql.Session, keyspace string) (*ringTable, error) {
	meta, errMeta := session.KeyspaceMetadata(keyspace)
	if errMeta != nil {
		return nil, fmt.Errorf("reading keyspace metadata [Keyspace=%v]: %w", keyspace, errMeta)
	}
	if !strings.HasSuffix(meta.StrategyClass, "NetworkTopologyStrategy") {
		return nil, fmt.Errorf("%w: strategy %v [Keyspace=%v]", ErrUnroutableKeyspace, meta.StrategyClass, keyspace)
	}

	var initialTablets *int
	errTablets := session.Query("SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = ?", keyspace).Scan(&initialTablets)
	switch {
	case errors.Is(errTablets, gocql.ErrNotFound):
	case errTablets != nil:
		return nil, fmt.Errorf("reading tablet settings [Keyspace=%v]: %w", keyspace, errTablets)
	case initialTablets != nil:
		return nil, fmt.Errorf("%w: tablets enabled [Keyspace=%v]", ErrUnroutableKeyspace, keyspace)
	}

	byDatacenter := map[string][]ringHost{}
	for _, host := range session.GetHosts() {
		if host.Partitioner() != "" && !strings.HasSuffix(host.Partitioner(), "Murmur3Partitioner") {
			return nil, fmt.Errorf("%w: partitioner %v [Keyspace=%v]", ErrUnroutableKeyspace, host.Partitioner(), keyspace)
		}
		entry := ringHost{id: host.HostID(), rack: host.Rack(), up: host.IsUp()}
		for _, raw := range host.Tokens() {
			token, errToken := strconv.ParseInt(raw, 10, 64)
			if errToken != nil {
				return nil, fmt.Errorf("parsing token [Host=%v]: %w", host.HostID(), errToken)
			}
			entry.tokens = append(entry.tokens, token)
		}
		byDatacenter[host.DataCenter()] = append(byDatacenter[host.DataCenter()], entry)
	}

	datacenter, factor := "", 0
	for name, raw := range meta.StrategyOptions {
		if _, known := byDatacenter[name]; !known {
			continue
		}
		parsed, errFactor := strconv.Atoi(fmt.Sprint(raw))
		if errFactor != nil || parsed <= 0 {
			continue
		}
		if datacenter != "" {
			return nil, fmt.Errorf("%w: replicated to several datacenters [Keyspace=%v]", ErrUnroutableKeyspace, keyspace)
		}
		datacenter, factor = name, parsed
	}
	if datacenter == "" {
		return nil, fmt.Errorf("%w: no replicated datacenter [Keyspace=%v]", ErrUnroutableKeyspace, keyspace)
	}

	table := buildRingTable(byDatacenter[datacenter], factor)
	if table == nil {
		return nil, fmt.Errorf("%w: no tokens known [Keyspace=%v]", ErrUnroutableKeyspace, keyspace)
	}
	return table, nil
}
