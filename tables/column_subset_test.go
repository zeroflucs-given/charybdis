package tables_test

import (
	"context"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"

	"github.com/zeroflucs-given/charybdis/metadata"
	"github.com/zeroflucs-given/charybdis/tables"
)

// ColumnSubsetRow has several non-key columns so a write can name a subset of them
type ColumnSubsetRow struct {
	ID    string `cql:"id"`
	Label string `cql:"label"`
	Count int    `cql:"count"`
	Note  string `cql:"note"`
}

var columnSubsetSpec = func() *metadata.TableSpecification {
	cols := []*metadata.ColumnSpecification{
		{Name: "id", CQLType: "varchar", IsPartitioningKey: true},
		{Name: "label", CQLType: "text"},
		{Name: "count", CQLType: "int"},
		{Name: "note", CQLType: "text"},
	}
	return &metadata.TableSpecification{
		Name:         "column_subset",
		Columns:      cols,
		Partitioning: []*metadata.PartitioningColumn{{Column: cols[0], Order: 1}},
	}
}()

// columnSubsetCodec is the hand-written equivalent of a crudli-generated row codec
type columnSubsetCodec struct{}

func (columnSubsetCodec) Columns() []string {
	return []string{"id", "label", "count", "note"}
}

func (columnSubsetCodec) ScanNext(iter *gocql.Iter, scratch []any) (*ColumnSubsetRow, bool) {
	v := &ColumnSubsetRow{}
	scratch[0] = &v.ID
	scratch[1] = &v.Label
	scratch[2] = &v.Count
	scratch[3] = &v.Note
	if !iter.Scan(scratch...) {
		return nil, false
	}
	return v, true
}

func (columnSubsetCodec) BindColumns(v *ColumnSubsetRow, names []string) []any {
	out := make([]any, len(names))
	for i, n := range names {
		switch n {
		case "id":
			out[i] = v.ID
		case "label":
			out[i] = v.Label
		case "count":
			out[i] = v.Count
		case "note":
			out[i] = v.Note
		}
	}
	return out
}

func columnSubsetManager(t testing.TB, opts ...tables.ManagerOption) tables.TableManager[ColumnSubsetRow] {
	manager, err := tables.NewTableManager[ColumnSubsetRow](context.Background(), append([]tables.ManagerOption{
		tables.WithCluster(testClusterConfig),
		tables.WithKeyspace(TestKeyspace),
		tables.WithTableSpecification(columnSubsetSpec),
	}, opts...)...)
	require.NoError(t, err, "Should not error starting up")
	return manager
}

// TestUpsertColumnSubsetLeavesOtherCellsUntouched checks both mapping paths write only the named columns
func TestUpsertColumnSubsetLeavesOtherCellsUntouched(t *testing.T) {
	ctx := context.Background()
	managers := map[string]tables.TableManager[ColumnSubsetRow]{
		"reflection": columnSubsetManager(t),
		"codec":      columnSubsetManager(t, tables.WithRowCodec[ColumnSubsetRow](columnSubsetCodec{})),
	}

	for name, manager := range managers {
		t.Run(name, func(t *testing.T) {
			id := "subset-" + name
			// Plain upserts throughout: an LWT insert takes a server-assigned timestamp that can
			// outrank an immediately following client-timestamped write
			require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: id, Label: "initial", Count: 1, Note: "keep"}))

			// The instance carries a different label and note, but only count is named
			stale := &ColumnSubsetRow{ID: id, Label: "stale", Count: 2, Note: "stale"}
			require.NoError(t, manager.Upsert(ctx, stale, tables.WithUpsertColumns("count")))
			// A second write with the same subset exercises the cached statement
			stale.Count = 3
			require.NoError(t, manager.Upsert(ctx, stale, tables.WithUpsertColumns("count")))

			fetched, err := manager.GetByPartitionKey(ctx, id)
			require.NoError(t, err)
			require.Equal(t, &ColumnSubsetRow{ID: id, Label: "initial", Count: 3, Note: "keep"}, fetched)

			// Two subset options union, in any order, and duplicates are fine
			require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: id, Label: "second", Count: 9, Note: "second"},
				tables.WithUpsertColumns("note", "label"), tables.WithUpsertColumns("label")))
			fetched, err = manager.GetByPartitionKey(ctx, id)
			require.NoError(t, err)
			require.Equal(t, &ColumnSubsetRow{ID: id, Label: "second", Count: 3, Note: "second"}, fetched)
		})
	}
}

// TestUpsertColumnSubsetWithOtherOptions checks the builder path keeps the subset when other options apply
func TestUpsertColumnSubsetWithOtherOptions(t *testing.T) {
	ctx := context.Background()
	manager := columnSubsetManager(t)
	const id = "subset-ttl"
	require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: id, Label: "initial", Count: 1, Note: "keep"}))

	require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: id, Label: "stale", Count: 5, Note: "stale"},
		tables.WithUpsertColumns("count"), tables.WithTTL(time.Second)))

	fetched, err := manager.GetByPartitionKey(ctx, id)
	require.NoError(t, err)
	require.Equal(t, &ColumnSubsetRow{ID: id, Label: "initial", Count: 5, Note: "keep"}, fetched)

	// Only the named cell carried the TTL
	time.Sleep(2 * time.Second)
	fetched, err = manager.GetByPartitionKey(ctx, id)
	require.NoError(t, err)
	require.Equal(t, &ColumnSubsetRow{ID: id, Label: "initial", Count: 0, Note: "keep"}, fetched)
}

// TestUpsertColumnSubsetOnMissingRow documents that a subset write creates a row holding only the named cells
func TestUpsertColumnSubsetOnMissingRow(t *testing.T) {
	ctx := context.Background()
	manager := columnSubsetManager(t)
	const id = "subset-missing"

	require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: id, Label: "ignored", Count: 4, Note: "ignored"},
		tables.WithUpsertColumns("count")))

	fetched, err := manager.GetByPartitionKey(ctx, id)
	require.NoError(t, err)
	require.Equal(t, &ColumnSubsetRow{ID: id, Count: 4}, fetched)
}

// TestUpdateColumnSubset checks Update accepts the option and still requires the row to exist
func TestUpdateColumnSubset(t *testing.T) {
	ctx := context.Background()
	managers := map[string]tables.TableManager[ColumnSubsetRow]{
		"reflection": columnSubsetManager(t),
		"codec":      columnSubsetManager(t, tables.WithRowCodec[ColumnSubsetRow](columnSubsetCodec{})),
	}

	for name, manager := range managers {
		t.Run(name, func(t *testing.T) {
			id := "subset-update-" + name
			require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: id, Label: "initial", Count: 1, Note: "keep"}))

			require.NoError(t, manager.Update(ctx, &ColumnSubsetRow{ID: id, Label: "changed", Count: 7, Note: "stale"},
				tables.WithUpsertColumns("label", "count")))

			fetched, err := manager.GetByPartitionKey(ctx, id)
			require.NoError(t, err)
			require.Equal(t, &ColumnSubsetRow{ID: id, Label: "changed", Count: 7, Note: "keep"}, fetched)

			err = manager.Update(ctx, &ColumnSubsetRow{ID: id + "-absent", Count: 1}, tables.WithUpsertColumns("count"))
			require.ErrorIs(t, err, tables.ErrPreconditionFailed)
		})
	}
}

// TestColumnSubsetRejectsInvalidColumns checks key, unknown and empty subsets are programmer errors
func TestColumnSubsetRejectsInvalidColumns(t *testing.T) {
	ctx := context.Background()
	manager := columnSubsetManager(t)
	row := &ColumnSubsetRow{ID: "subset-invalid", Count: 1}

	for _, columns := range [][]string{{"id"}, {"missing"}, {"count", "id"}, {}} {
		require.ErrorIs(t, manager.Upsert(ctx, row, tables.WithUpsertColumns(columns...)), tables.ErrInvalidColumnSubset, "columns %v", columns)
		require.ErrorIs(t, manager.Update(ctx, row, tables.WithUpsertColumns(columns...)), tables.ErrInvalidColumnSubset, "columns %v", columns)
	}

	fetched, err := manager.GetByPartitionKey(ctx, "subset-invalid")
	require.NoError(t, err)
	require.Nil(t, fetched, "Rejected writes must not reach the table")
}
