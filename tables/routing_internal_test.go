package tables

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func testRing() []ringHost {
	return []ringHost{
		{id: "a1", rack: "a", up: true, tokens: []int64{-900, -300, 300}},
		{id: "a2", rack: "a", up: true, tokens: []int64{-800, -200, 400}},
		{id: "b1", rack: "b", up: true, tokens: []int64{-700, -100, 500}},
		{id: "b2", rack: "b", up: true, tokens: []int64{-600, 0, 600}},
		{id: "c1", rack: "c", up: true, tokens: []int64{-500, 100, 700}},
		{id: "c2", rack: "c", up: true, tokens: []int64{-400, 200, 800}},
	}
}

func replicaIDs(table *ringTable, index int) []string {
	out := make([]string, 0, len(table.replicas[index]))
	for _, host := range table.replicas[index] {
		out = append(out, table.hosts[host].id)
	}
	return out
}

// TestBuildRingTableSpreadsRacks checks every range gets one replica per rack when racks match the factor
func TestBuildRingTableSpreadsRacks(t *testing.T) {
	table := buildRingTable(testRing(), 3)
	require.NotNil(t, table, "Should build a table")
	require.Len(t, table.tokens, 18, "Should index every vnode")
	require.Equal(t, []string{"a", "b", "c"}, table.racks, "Should list racks in order")

	for i := range table.tokens {
		racks := map[string]bool{}
		for _, host := range table.replicas[i] {
			racks[table.hosts[host].rack] = true
		}
		require.Len(t, table.replicas[i], 3, "Should place three replicas")
		require.Len(t, racks, 3, "Should place one replica per rack")
	}

	require.Equal(t, []string{"a1", "b1", "c1"}, replicaIDs(table, 0), "Should walk the ring from the owning vnode, skipping covered racks")
}

// TestBuildRingTableReusesRacks checks a factor above the rack count fills from skipped nodes in ring order
func TestBuildRingTableReusesRacks(t *testing.T) {
	hosts := []ringHost{
		{id: "a1", rack: "a", up: true, tokens: []int64{10}},
		{id: "a2", rack: "a", up: true, tokens: []int64{20}},
		{id: "b1", rack: "b", up: true, tokens: []int64{30}},
	}
	table := buildRingTable(hosts, 3)
	require.Equal(t, []string{"a1", "b1", "a2"}, replicaIDs(table, 0), "Should hold the second rack-a node until every rack is covered")

	require.Nil(t, buildRingTable(nil, 3), "Should not build without hosts")
	require.Nil(t, buildRingTable(hosts, 0), "Should not build without a factor")
	require.Len(t, buildRingTable(hosts, 5).replicas[0], 3, "Should cap the factor at the node count")
}

// TestReplicaFor checks token ownership, wrap-around, rack preference and down nodes
func TestReplicaFor(t *testing.T) {
	table := buildRingTable(testRing(), 3)

	require.Equal(t, "a1", table.replicaFor(-900, "a"), "Should own its exact token")
	require.Equal(t, "a1", table.replicaFor(-1000, "a"), "Should own tokens below its vnode")
	require.Equal(t, "b1", table.replicaFor(-1000, "b"), "Should prefer the requested rack")
	require.Equal(t, "a1", table.replicaFor(900, "a"), "Should wrap past the last vnode to the first")
	require.Equal(t, "a1", table.replicaFor(math.MaxInt64, "a"), "Should wrap at the top of the range")
	require.Equal(t, "a1", table.replicaFor(-1000, "z"), "Should fall back to the first replica for an unknown rack")

	hosts := testRing()
	hosts[0].up = false
	table = buildRingTable(hosts, 3)
	require.Equal(t, "b1", table.replicaFor(-1000, "a"), "Should skip a down replica")

	for i := range hosts {
		hosts[i].up = false
	}
	require.Empty(t, buildRingTable(hosts, 3).replicaFor(-1000, "a"), "Should route nowhere when no replica is up")
}

// TestNextRackRotates checks calls cycle through racks
func TestNextRackRotates(t *testing.T) {
	table := buildRingTable(testRing(), 3)
	router := &nodeRouter{}

	seen := map[string]int{}
	for range 9 {
		seen[router.nextRack(table)]++
	}
	require.Equal(t, map[string]int{"a": 3, "b": 3, "c": 3}, seen, "Should spread calls evenly")
	require.Empty(t, router.nextRack(&ringTable{}), "Should cope with no racks")
}

// TestMurmur3TokenBoundaries checks block and tail handling stay stable
func TestMurmur3TokenBoundaries(t *testing.T) {
	require.Equal(t, int64(0), murmur3Token(nil), "Should hash empty input to zero")

	seen := map[int64]bool{}
	for length := range 40 {
		data := make([]byte, length)
		for i := range data {
			data[i] = byte(200 + i)
		}
		seen[murmur3Token(data)] = true
	}
	require.Len(t, seen, 40, "Should hash each length differently")
}
