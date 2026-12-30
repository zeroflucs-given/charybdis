package tables

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"
	"golang.org/x/sync/errgroup"
)

const (
	// DefaultManyBatchStatements caps the statements UpsertMany sends in one batch
	DefaultManyBatchStatements = 100
	// DefaultManyBatchBytes caps the approximate payload UpsertMany sends in one batch
	DefaultManyBatchBytes = 96 << 10
)

// BatchRouting selects how UpsertMany groups rows into batches
type BatchRouting int

const (
	// BatchRoutingNone batches rows in input order and lets the driver choose the coordinator
	BatchRoutingNone BatchRouting = iota
	// BatchRoutingNode groups rows by a node holding their replica and sends each group to that node
	BatchRoutingNode
)

// UpsertManyItem is one row for UpsertMany. Columns, when set, restricts the write to those non-key columns.
type UpsertManyItem[T any] struct {
	Instance *T
	Columns  []string
}

// UpsertManyStats reports how an UpsertMany call was sent
type UpsertManyStats struct {
	Batches   int // Batches executed
	Routed    int // Batches sent to a node chosen for holding every row's replica
	Fallbacks int // Routed batches re-sent unrouted after the chosen node failed
}

type upsertManyConfig struct {
	routing    BatchRouting
	statements int
	bytes      int
	stats      *UpsertManyStats
}

// UpsertManyOption configures an UpsertMany call
type UpsertManyOption func(*upsertManyConfig)

// WithBatchRouting selects how rows are grouped into batches
func WithBatchRouting(routing BatchRouting) UpsertManyOption {
	return func(c *upsertManyConfig) { c.routing = routing }
}

// WithBatchLimits caps the statements and approximate bytes in one batch; non-positive values keep the default
func WithBatchLimits(statements, bytes int) UpsertManyOption {
	return func(c *upsertManyConfig) {
		if statements > 0 {
			c.statements = statements
		}
		if bytes > 0 {
			c.bytes = bytes
		}
	}
}

// WithUpsertManyStats fills stats once the call returns
func WithUpsertManyStats(stats *UpsertManyStats) UpsertManyOption {
	return func(c *upsertManyConfig) { c.stats = stats }
}

type manyEntry struct {
	stmt string
	args []any
	size int
}

type manyChunk struct {
	host    string
	entries []manyEntry
}

// UpsertMany upserts rows from any number of partitions as unlogged batches. Batches are not atomic,
// individually or together: a failed call may have written some rows.
func (t *tableManagerImpl[T]) UpsertMany(ctx context.Context, items []UpsertManyItem[T], opts ...UpsertManyOption) error {
	if len(items) == 0 {
		return nil
	}

	cfg := upsertManyConfig{statements: DefaultManyBatchStatements, bytes: DefaultManyBatchBytes}
	for _, opt := range opts {
		opt(&cfg)
	}

	return doWithTracing(ctx, t.Tracer, t.Name, "UpsertMany", t.TraceAttributes, t.DoTracing, func(ctx context.Context) error {
		for _, item := range items {
			if errPre := t.runPreHooks(ctx, item.Instance); errPre != nil {
				return errPre
			}
		}

		entries, errBind := t.bindManyEntries(items)
		if errBind != nil {
			return errBind
		}
		chunks := t.chunkManyEntries(ctx, entries, &cfg)

		var routed, fallbacks atomic.Int64
		grp, grpCtx := errgroup.WithContext(ctx)
		for _, chunk := range chunks {
			grp.Go(func() error {
				errExec := t.executeManyChunk(grpCtx, chunk.host, chunk.entries)
				if chunk.host == "" {
					return errExec
				}
				if errExec == nil {
					routed.Add(1)
					return nil
				}
				if grpCtx.Err() != nil {
					return errExec
				}
				// The chosen node may be down or unknown to the pool; any replica can still take the batch
				fallbacks.Add(1)
				return t.executeManyChunk(grpCtx, "", chunk.entries)
			})
		}
		errWait := grp.Wait()

		if cfg.stats != nil {
			*cfg.stats = UpsertManyStats{Batches: len(chunks), Routed: int(routed.Load()), Fallbacks: int(fallbacks.Load())}
		}
		if errWait != nil {
			return errWait
		}

		for _, item := range items {
			if errPost := t.runPostHooks(ctx, item.Instance); errPost != nil {
				return errPost
			}
		}
		return nil
	})
}

// bindManyEntries resolves every row's statement and values before anything executes
func (t *tableManagerImpl[T]) bindManyEntries(items []UpsertManyItem[T]) ([]manyEntry, error) {
	entries := make([]manyEntry, 0, len(items))

	var scratch *gocqlx.Batch
	queries := map[string]*gocqlx.Queryx{}
	defer func() {
		for _, query := range queries {
			query.Release()
		}
	}()

	for _, item := range items {
		stmt, names := t.upsertStmt, t.upsertNames
		if len(item.Columns) > 0 {
			canonical, errSubset := t.canonicalColumnSubset(item.Columns)
			if errSubset != nil {
				return nil, errSubset
			}
			prepared := t.subsetStatement(writeKindUpsert, canonical)
			stmt, names = prepared.stmt, prepared.names
		}

		var args []any
		if t.codec != nil {
			args = t.codec.BindColumns(item.Instance, names)
		} else {
			query, ok := queries[stmt]
			if !ok {
				query = t.Session.Query(stmt, names)
				queries[stmt] = query
			}
			if scratch == nil {
				scratch = t.Session.Batch(gocql.UnloggedBatch)
			}
			if errBind := scratch.BindStruct(query, item.Instance); errBind != nil {
				return nil, fmt.Errorf("binding upsert: %w", errBind)
			}
			args = scratch.Entries[len(scratch.Entries)-1].Args
		}

		entries = append(entries, manyEntry{stmt: stmt, args: args, size: approximateSize(args)})
	}

	return entries, nil
}

// approximateSize estimates a statement's share of a batch frame
func approximateSize(args []any) int {
	size := 16
	for _, arg := range args {
		switch v := arg.(type) {
		case string:
			size += 4 + len(v)
		case []byte:
			size += 4 + len(v)
		case map[string]string:
			for key, value := range v {
				size += 8 + len(key) + len(value)
			}
		case map[string]float64:
			for key := range v {
				size += 16 + len(key)
			}
		default:
			size += 12
		}
	}
	return size
}

// chunkManyEntries groups entries by target node and splits each group at the batch limits
func (t *tableManagerImpl[T]) chunkManyEntries(ctx context.Context, entries []manyEntry, cfg *upsertManyConfig) []manyChunk {
	groups := map[string][]manyEntry{}
	order := []string{}

	var table *ringTable
	rack := ""
	if cfg.routing == BatchRoutingNode {
		if table = t.router.current(t.Session.Session, t.Logger); table != nil {
			rack = t.router.nextRack(table)
		}
	}

	for _, entry := range entries {
		host := ""
		if table != nil {
			host = t.replicaForEntry(ctx, table, rack, entry)
		}
		if _, ok := groups[host]; !ok {
			order = append(order, host)
		}
		groups[host] = append(groups[host], entry)
	}

	chunks := make([]manyChunk, 0, len(order)+len(entries)/cfg.statements)
	for _, host := range order {
		group := groups[host]
		start, size := 0, 0
		for i, entry := range group {
			if i > start && (i-start >= cfg.statements || size+entry.size > cfg.bytes) {
				chunks = append(chunks, manyChunk{host: host, entries: group[start:i]})
				start, size = i, 0
			}
			size += entry.size
		}
		chunks = append(chunks, manyChunk{host: host, entries: group[start:]})
	}
	return chunks
}

// replicaForEntry resolves the node to send an entry to, or "" when it cannot be routed
func (t *tableManagerImpl[T]) replicaForEntry(ctx context.Context, table *ringTable, rack string, entry manyEntry) string {
	query := t.Session.Session.Query(entry.stmt, entry.args...).WithContext(ctx)
	defer query.Release()

	key, errKey := query.GetRoutingKey()
	if errKey != nil || key == nil {
		return ""
	}
	return table.replicaFor(murmur3Token(key), rack)
}

func (t *tableManagerImpl[T]) executeManyChunk(ctx context.Context, host string, entries []manyEntry) error {
	batch := t.Session.Batch(gocql.UnloggedBatch)
	batch.SetConsistency(t.writeConsistency)
	for _, entry := range entries {
		batch.Query(entry.stmt, entry.args...)
	}
	if host != "" {
		batch.SetHostID(host)
	}

	retryCtx, cancel := context.WithTimeout(ctx, t.queryTimeout)
	defer cancel()
	return retryWriteTimeouts(retryCtx, t.Logger, "upsert many", func() error {
		return t.Session.ExecuteBatch(batch.WithContext(retryCtx))
	})
}
