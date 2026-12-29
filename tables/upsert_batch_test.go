package tables_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/gocql/gocql"
	"github.com/stretchr/testify/require"

	"github.com/zeroflucs-given/charybdis/tables"
)

func reflectionItemManager(t testing.TB, opts ...tables.ManagerOption) tables.TableManager[OrderItem] {
	base := []tables.ManagerOption{
		tables.WithCluster(testClusterConfig),
		tables.WithKeyspace(TestKeyspace),
		tables.WithTableSpecification(OrderItemsTableSpec),
	}
	manager, err := tables.NewTableManager[OrderItem](context.Background(), append(base, opts...)...)
	require.NoError(t, err, "Should not error starting up")
	return manager
}

func orderItems(orderID string, count int) []*OrderItem {
	items := make([]*OrderItem, 0, count)
	for i := range count {
		items = append(items, &OrderItem{OrderID: orderID, ItemID: fmt.Sprintf("item-%04d", i), Quantity: i})
	}
	return items
}

func readOrderItems(t *testing.T, manager tables.TableManager[OrderItem], orderID string) []*OrderItem {
	t.Helper()
	var scanner tables.GreedyScanner[OrderItem]
	require.NoError(t, manager.SelectByPartitionKey(context.Background(), scanner.OnPage, nil, orderID), "Should not error reading")
	return scanner.Result()
}

// TestUpsertBatch checks one partition's rows land through both binding paths
func TestUpsertBatch(t *testing.T) {
	managers := map[string]tables.TableManager[OrderItem]{
		"codec":      codecManager(t),
		"reflection": reflectionItemManager(t),
	}

	for name, manager := range managers {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			orderID := "upsert-batch-" + name

			require.NoError(t, manager.UpsertBatch(ctx, nil), "Should accept an empty batch")
			require.NoError(t, manager.UpsertBatch(ctx, orderItems(orderID, 25)), "Should write the batch")

			stored := readOrderItems(t, manager, orderID)
			require.Len(t, stored, 25, "Should read back every row")
			require.Equal(t, "item-0000", stored[0].ItemID, "Should cluster by item")
			require.Equal(t, 24, stored[24].Quantity, "Should persist values")

			changed := orderItems(orderID, 25)
			changed[3].Quantity = 99
			require.NoError(t, manager.UpsertBatch(ctx, changed), "Should overwrite existing rows")
			require.Equal(t, 99, readOrderItems(t, manager, orderID)[3].Quantity, "Should persist the overwrite")
		})
	}
}

// TestUpsertBatchSplitsLargeInput checks inputs above the statement cap are written in full
func TestUpsertBatchSplitsLargeInput(t *testing.T) {
	manager := codecManager(t)
	orderID := "upsert-batch-split"

	require.NoError(t, manager.UpsertBatch(context.Background(), orderItems(orderID, tables.MaxBatchStatements+7)), "Should write the batches")
	require.Len(t, readOrderItems(t, manager, orderID), tables.MaxBatchStatements+7, "Should read back every row")
}

// TestUpsertBatchRejectsMixedPartitions checks nothing is written when rows span partitions,
// even when the stray row sits beyond the first batch
func TestUpsertBatchRejectsMixedPartitions(t *testing.T) {
	manager := codecManager(t)
	orderID := "upsert-batch-mixed"

	items := orderItems(orderID, tables.MaxBatchStatements+2)
	items[len(items)-1].OrderID = "upsert-batch-mixed-other"

	errBatch := manager.UpsertBatch(context.Background(), items)
	require.ErrorIs(t, errBatch, tables.ErrBatchSpansPartitions, "Should reject rows from different partitions")
	require.Empty(t, readOrderItems(t, manager, orderID), "Should write nothing from a rejected batch")
}

// TestUpsertBatchHooks checks hooks fire per row and a failing pre-hook stops the write
func TestUpsertBatchHooks(t *testing.T) {
	ctx := context.Background()
	manager := reflectionItemManager(t)

	var pre, post int
	manager.AddPreChangeHook(func(context.Context, *OrderItem) error { pre++; return nil })
	manager.AddPostChangeHook(func(context.Context, *OrderItem) error { post++; return nil })

	require.NoError(t, manager.UpsertBatch(ctx, orderItems("upsert-batch-hooks", 4)), "Should write the batch")
	require.Equal(t, 4, pre, "Should run the pre-hook per row")
	require.Equal(t, 4, post, "Should run the post-hook per row")

	errHook := errors.New("hook refused")
	manager.AddPreChangeHook(func(context.Context, *OrderItem) error { return errHook })
	require.ErrorIs(t, manager.UpsertBatch(ctx, orderItems("upsert-batch-hooks-refused", 4)), errHook, "Should surface the hook error")
	require.Empty(t, readOrderItems(t, manager, "upsert-batch-hooks-refused"), "Should write nothing when a pre-hook fails")
}

// TestUpsertBatchUsesWriteConsistency checks batches run at the manager's write consistency.
// The test keyspace has one replica, so TWO can never be met.
func TestUpsertBatchUsesWriteConsistency(t *testing.T) {
	manager := reflectionItemManager(t, tables.WithDefaultWriteConsistency(gocql.Two))

	errBatch := manager.UpsertBatch(context.Background(), orderItems("upsert-batch-consistency", 2))

	var unavailable *gocql.RequestErrUnavailable
	require.ErrorAs(t, errBatch, &unavailable, "Should be unable to meet TWO")
	require.Equal(t, gocql.Two, unavailable.Consistency)
}
