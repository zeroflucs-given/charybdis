package tables_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/gocql/gocql"
	"github.com/scylladb/gocqlx/v3"
	"github.com/stretchr/testify/require"

	"github.com/zeroflucs-given/charybdis/tables"
)

const routingKeyspace = "charybdis_routing_tests"

func testSession(t *testing.T) gocqlx.Session {
	t.Helper()
	session, err := gocqlx.WrapSession(gocql.NewSession(*testClusterConfig()))
	require.NoError(t, err, "Should connect")
	t.Cleanup(session.Close)
	return session
}

// routedItemManager uses a vnode keyspace on NetworkTopologyStrategy, the layout node routing supports
func routedItemManager(t *testing.T) tables.TableManager[OrderItem] {
	t.Helper()
	session := testSession(t)

	var datacenter string
	require.NoError(t, session.Query("SELECT data_center FROM system.local", nil).Scan(&datacenter), "Should read the datacenter")
	require.NoError(t, session.ExecStmt(fmt.Sprintf(
		"CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', '%s': 1} AND tablets = {'enabled': false}",
		routingKeyspace, datacenter)), "Should create the keyspace")
	require.NoError(t, session.ExecStmt(fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s.order_items (order_id varchar, item_id varchar, quantity int, primary key((order_id), item_id))",
		routingKeyspace)), "Should create the table")

	manager, err := tables.NewTableManager[OrderItem](context.Background(),
		tables.WithCluster(testClusterConfig),
		tables.WithKeyspace(routingKeyspace),
		tables.WithTableSpecification(OrderItemsTableSpec),
		tables.WithRowCodec[OrderItem](orderItemCodec{}))
	require.NoError(t, err, "Should not error starting up")
	return manager
}

func manyItems(prefix string, orders, perOrder int) []tables.UpsertManyItem[OrderItem] {
	items := make([]tables.UpsertManyItem[OrderItem], 0, orders*perOrder)
	for o := range orders {
		for i := range perOrder {
			items = append(items, tables.UpsertManyItem[OrderItem]{
				Instance: &OrderItem{OrderID: fmt.Sprintf("%s-%03d", prefix, o), ItemID: fmt.Sprintf("item-%02d", i), Quantity: o*100 + i},
			})
		}
	}
	return items
}

// TestUpsertManyUnrouted checks rows across partitions land through both binding paths
func TestUpsertManyUnrouted(t *testing.T) {
	managers := map[string]tables.TableManager[OrderItem]{
		"codec":      codecManager(t),
		"reflection": reflectionItemManager(t),
	}

	for name, manager := range managers {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			prefix := "upsert-many-" + name

			require.NoError(t, manager.UpsertMany(ctx, nil), "Should accept no rows")

			var stats tables.UpsertManyStats
			items := manyItems(prefix, 30, 4)
			require.NoError(t, manager.UpsertMany(ctx, items, tables.WithBatchLimits(50, 0), tables.WithUpsertManyStats(&stats)), "Should write the rows")
			require.Equal(t, tables.UpsertManyStats{Batches: 3}, stats, "Should split 120 rows into three unrouted batches")

			for o := range 30 {
				stored := readOrderItems(t, manager, fmt.Sprintf("%s-%03d", prefix, o))
				require.Len(t, stored, 4, "Should read back every row of the partition")
				require.Equal(t, o*100+3, stored[3].Quantity, "Should persist values")
			}
		})
	}
}

// TestUpsertManyRoutedByNode checks every batch is sent to a replica node on a routable keyspace
func TestUpsertManyRoutedByNode(t *testing.T) {
	manager := routedItemManager(t)
	ctx := context.Background()

	var stats tables.UpsertManyStats
	items := manyItems("routed", 40, 3)
	require.NoError(t, manager.UpsertMany(ctx, items,
		tables.WithBatchRouting(tables.BatchRoutingNode), tables.WithBatchLimits(25, 0), tables.WithUpsertManyStats(&stats)), "Should write the rows")
	require.Positive(t, stats.Batches, "Should send batches")
	require.Equal(t, stats.Batches, stats.Routed, "Should route every batch to a replica")
	require.Zero(t, stats.Fallbacks, "Should not fall back")

	for o := range 40 {
		require.Len(t, readOrderItems(t, manager, fmt.Sprintf("routed-%03d", o)), 3, "Should read back every row")
	}
}

// TestUpsertManyFallsBackOnUnroutableKeyspace checks routing is skipped where the layout is unsupported
func TestUpsertManyFallsBackOnUnroutableKeyspace(t *testing.T) {
	manager := codecManager(t)

	var stats tables.UpsertManyStats
	require.NoError(t, manager.UpsertMany(context.Background(), manyItems("unroutable", 5, 2),
		tables.WithBatchRouting(tables.BatchRoutingNode), tables.WithUpsertManyStats(&stats)), "Should write the rows")
	require.Equal(t, tables.UpsertManyStats{Batches: 1}, stats, "Should send one unrouted batch")
	require.Len(t, readOrderItems(t, manager, "unroutable-004"), 2, "Should read back the rows")
}

// TestUpsertManyColumnSubsets checks rows in one call may write different columns
func TestUpsertManyColumnSubsets(t *testing.T) {
	manager := columnSubsetManager(t)
	ctx := context.Background()

	require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: "many-a", Label: "old", Count: 1, Note: "keep"}), "Should seed a row")
	require.NoError(t, manager.Upsert(ctx, &ColumnSubsetRow{ID: "many-b", Label: "old", Count: 1, Note: "keep"}), "Should seed a row")

	items := []tables.UpsertManyItem[ColumnSubsetRow]{
		{Instance: &ColumnSubsetRow{ID: "many-a", Label: "new", Count: 9, Note: "dropped"}, Columns: []string{"label"}},
		{Instance: &ColumnSubsetRow{ID: "many-b", Label: "dropped", Count: 7, Note: "new"}, Columns: []string{"count", "note"}},
		{Instance: &ColumnSubsetRow{ID: "many-c", Label: "whole", Count: 3, Note: "row"}},
	}
	require.NoError(t, manager.UpsertMany(ctx, items), "Should write mixed column sets")

	a, errA := manager.GetByPrimaryKey(ctx, "many-a")
	require.NoError(t, errA, "Should read")
	require.Equal(t, ColumnSubsetRow{ID: "many-a", Label: "new", Count: 1, Note: "keep"}, *a, "Should write only the label")

	b, errB := manager.GetByPrimaryKey(ctx, "many-b")
	require.NoError(t, errB, "Should read")
	require.Equal(t, ColumnSubsetRow{ID: "many-b", Label: "old", Count: 7, Note: "new"}, *b, "Should write only count and note")

	c, errC := manager.GetByPrimaryKey(ctx, "many-c")
	require.NoError(t, errC, "Should read")
	require.Equal(t, ColumnSubsetRow{ID: "many-c", Label: "whole", Count: 3, Note: "row"}, *c, "Should write the whole row")

	errInvalid := manager.UpsertMany(ctx, []tables.UpsertManyItem[ColumnSubsetRow]{{Instance: &ColumnSubsetRow{ID: "many-d"}, Columns: []string{"id"}}})
	require.ErrorIs(t, errInvalid, tables.ErrInvalidColumnSubset, "Should reject a key column")
}

// TestUpsertManyHooks checks hooks fire per row
func TestUpsertManyHooks(t *testing.T) {
	manager := reflectionItemManager(t)

	var pre, post int
	manager.AddPreChangeHook(func(ctx context.Context, item *OrderItem) error { pre++; return nil })
	manager.AddPostChangeHook(func(ctx context.Context, item *OrderItem) error { post++; return nil })

	require.NoError(t, manager.UpsertMany(context.Background(), manyItems("many-hooks", 3, 2)), "Should write")
	require.Equal(t, 6, pre, "Should run a pre hook per row")
	require.Equal(t, 6, post, "Should run a post hook per row")
}

// TestMurmur3TokenMatchesServer checks the client hash agrees with the cluster for single and composite keys
func TestMurmur3TokenMatchesServer(t *testing.T) {
	session := testSession(t)

	keys := []string{"a", "order-1", "exactly-16-bytes", "seventeen-bytes!!", "a much longer partition key that spans several blocks", "naïve-ключ-鍵", "ÿÿÿÿÿÿÿÿÿÿÿ"}
	for _, key := range keys {
		require.NoError(t, session.Session.Query("INSERT INTO "+TestKeyspace+".order_items (order_id, item_id, quantity) VALUES (?, 'token', 1)", key).Exec(), "Should insert [%q]", key)

		var token int64
		require.NoError(t, session.Session.Query("SELECT token(order_id) FROM "+TestKeyspace+".order_items WHERE order_id = ?", key).Scan(&token), "Should hash on the server [%q]", key)
		require.Equal(t, token, tables.Murmur3Token([]byte(key)), "Should match the server hash [%q]", key)
	}

	for i, pair := range [][2]string{{"owner-a", "kind-1"}, {"o", "k"}, {"a long owner key beyond one block", "kind-ÿ"}} {
		require.NoError(t, session.Session.Query("INSERT INTO "+TestKeyspace+".key_order (owner, kind, id) VALUES (?, ?, ?)", pair[0], pair[1], int64(i)).Exec(), "Should insert %v", pair)

		var composite []byte
		for _, part := range pair {
			composite = append(composite, byte(len(part)>>8), byte(len(part)))
			composite = append(composite, part...)
			composite = append(composite, 0)
		}
		var token int64
		require.NoError(t, session.Session.Query("SELECT token(owner, kind) FROM "+TestKeyspace+".key_order WHERE owner = ? AND kind = ?", pair[0], pair[1]).Scan(&token), "Should hash on the server %v", pair)
		require.Equal(t, token, tables.Murmur3Token(composite), "Should match the server hash %v", pair)
	}
}
