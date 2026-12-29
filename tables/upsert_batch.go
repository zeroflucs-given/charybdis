package tables

import (
	"context"
	"fmt"
	"reflect"
	"slices"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"
)

// MaxBatchStatements caps the statements sent in one batch; larger inputs are split.
const MaxBatchStatements = 500

// UpsertBatch upserts objects that share one partition key as unlogged batches. Nothing is written
// if the objects span partitions; an input split across batches is not atomic.
func (t *tableManagerImpl[T]) UpsertBatch(ctx context.Context, instances []*T) error {
	if len(instances) == 0 {
		return nil
	}

	return doWithTracing(ctx, t.Tracer, t.Name, "UpsertBatch", t.TraceAttributes, t.DoTracing, func(ctx context.Context) error {
		for _, instance := range instances {
			if errPre := t.runPreHooks(ctx, instance); errPre != nil {
				return errPre
			}
		}

		batches, errBuild := t.buildUpsertBatches(instances)
		if errBuild != nil {
			return errBuild
		}

		for _, batch := range batches {
			retryCtx, cancel := context.WithTimeout(ctx, t.queryTimeout)
			errExec := retryWriteTimeouts(retryCtx, t.Logger, "upsert batch", func() error {
				return t.Session.ExecuteBatch(batch.WithContext(retryCtx))
			})
			cancel()
			if errExec != nil {
				return errExec
			}
		}

		for _, instance := range instances {
			if errPost := t.runPostHooks(ctx, instance); errPost != nil {
				return errPost
			}
		}

		return nil
	})
}

// buildUpsertBatches binds every instance before anything executes, so a bad input writes nothing
func (t *tableManagerImpl[T]) buildUpsertBatches(instances []*T) ([]*gocqlx.Batch, error) {
	partitionIdx := make([]int, 0, len(t.tableSpec.Partitioning))
	for _, p := range t.tableSpec.Partitioning {
		partitionIdx = append(partitionIdx, slices.Index(t.upsertNames, p.Column.Name))
	}

	query := t.Session.Query(t.upsertStmt, t.upsertNames)
	defer query.Release()

	var partition []any
	batches := make([]*gocqlx.Batch, 0, (len(instances)+MaxBatchStatements-1)/MaxBatchStatements)
	for chunk := range slices.Chunk(instances, MaxBatchStatements) {
		batch := t.Session.Batch(gocql.UnloggedBatch)
		batch.SetConsistency(t.writeConsistency)

		for _, instance := range chunk {
			var errBind error
			if t.codec != nil {
				errBind = batch.Bind(query, t.codec.BindColumns(instance, t.upsertNames)...)
			} else {
				errBind = batch.BindStruct(query, instance)
			}
			if errBind != nil {
				return nil, fmt.Errorf("binding batch upsert: %w", errBind)
			}

			args := batch.Entries[len(batch.Entries)-1].Args
			if partition == nil {
				partition = make([]any, len(partitionIdx))
				for i, idx := range partitionIdx {
					partition[i] = args[idx]
				}
				continue
			}
			for i, idx := range partitionIdx {
				if !reflect.DeepEqual(partition[i], args[idx]) {
					return nil, ErrBatchSpansPartitions
				}
			}
		}
		batches = append(batches, batch)
	}

	return batches, nil
}
