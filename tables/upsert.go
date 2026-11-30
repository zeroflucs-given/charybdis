package tables

import (
	"context"
	"maps"
	"sync/atomic"

	"github.com/scylladb/gocqlx/v3"
	"github.com/scylladb/gocqlx/v3/qb"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// Upsert overwrites or inserts an object.
func (t *tableManagerImpl[T]) Upsert(ctx context.Context, instance *T, opts ...UpsertOption) error {
	return doWithTracing(ctx, t.Tracer, t.Name, "Upsert", t.TraceAttributes, t.DoTracing, func(ctx context.Context) error {
		return t.upsertInternal(ctx, instance, nil, opts...)
	})
}

// UpsertBulk upserts many objects in parallel, up to a given number. If the concurrency limit is not set,
// then a default of DefaultBulkConcurrency is used. The limit applies to statement executions only;
// preparation work (hooks, query building, binding) runs ahead on a bounded pool of workers.
func (t *tableManagerImpl[T]) UpsertBulk(ctx context.Context, instances []*T, concurrency int, opts ...UpsertOption) error {
	if concurrency <= 0 {
		concurrency = DefaultBulkConcurrency
	}

	return doWithTracing(ctx, t.Tracer, t.Name, "UpsertBulk", t.TraceAttributes, t.DoTracing, func(ctx context.Context) error {
		gate := make(execGate, concurrency)
		grp, grpCtx := errgroup.WithContext(ctx)

		// Twice the gate size keeps preparation ahead of execution without a goroutine per instance
		var next atomic.Int64
		workers := min(len(instances), concurrency*2)
		for range workers {
			grp.Go(func() error {
				for {
					i := int(next.Add(1)) - 1
					if i >= len(instances) || grpCtx.Err() != nil {
						return nil
					}
					if err := t.upsertInternal(grpCtx, instances[i], gate, opts...); err != nil {
						return err
					}
				}
			})
		}

		return grp.Wait()
	})
}

// upsertInternal is a helper function that performs a single upsert
func (t *tableManagerImpl[T]) upsertInternal(ctx context.Context, instance *T, gate execGate, opts ...UpsertOption) error {
	// Pre-change hooks
	errPre := t.runPreHooks(ctx, instance)
	if errPre != nil {
		return errPre
	}

	subset, hasSubset, onlySubset := columnSubsetFromOptions(opts)
	columns := t.nonKeyColumns
	if hasSubset {
		canonical, errSubset := t.canonicalColumnSubset(subset)
		if errSubset != nil {
			return errSubset
		}
		columns = canonical
	}

	// Option-free and subset-only writes use fixed statements and bind only column values
	stmt, names := t.upsertStmt, t.upsertNames
	if onlySubset {
		prepared := t.subsetStatement(writeKindUpsert, columns)
		stmt, names = prepared.stmt, prepared.names
	}

	var query *gocqlx.Queryx
	switch {
	case (len(opts) == 0 || onlySubset) && t.codec != nil:
		query = t.Session.Query(stmt, names).
			WithContext(ctx).
			Bind(t.codec.BindColumns(instance, names)...)
	case len(opts) == 0 || onlySubset:
		query = t.Session.Query(stmt, names).
			WithContext(ctx).
			BindStruct(instance)
	default:
		builder := qb.Update(t.qualifiedTableName).
			Set(columns...).
			Where(t.allKeyPredicates...)

		additionalVals := map[string]any{}

		for _, opt := range opts {
			builder = opt.applyToUpdateBuilder(builder)
			maps.Copy(additionalVals, opt.getMapData())
		}

		query = builder.QueryContext(ctx, t.Session).
			BindStructMap(instance, additionalVals)
	}
	query = query.Consistency(t.writeConsistency)

	defer query.Release()
	t.Logger.Debug("upsert by primary key", zap.Stringer("query", query))

	// The query timeout starts once we hold an execution slot, so queueing behind
	// other executions doesn't erode the budget for our own round-trips.
	if errGate := gate.enter(ctx); errGate != nil {
		return errGate
	}
	defer gate.exit()

	retryCtx, cancel := context.WithTimeout(ctx, t.queryTimeout)
	defer cancel()
	query = query.WithContext(retryCtx)

	if err := retryWriteTimeouts(retryCtx, t.Logger, "upsert", query.Exec); err != nil {
		return err
	}

	// Post-change hooks
	errPost := t.runPostHooks(ctx, instance)
	if errPost != nil {
		return errPost
	}

	return nil
}
