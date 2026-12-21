package picodata

import (
	"context"
	"net"
	"net/url"
	"slices"
	"testing"
	"time"

	"git.picodata.io/core/drivers/picodata-go/v2/bucket"
	"git.picodata.io/core/drivers/picodata-go/v2/internal/testenv"
	"git.picodata.io/core/drivers/picodata-go/v2/topology"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingBalanceStrategy counts calls to ordinary balancing
// and always selects the first pool.
type recordingBalanceStrategy struct {
	calls int
}

func (s *recordingBalanceStrategy) Next() uint64 {
	s.calls++
	return 0
}

func (*recordingBalanceStrategy) Type() string { return "Recording" }

func shardRoutingTestSetup(t *testing.T) (context.Context, *pgxpool.Config, *topology.ClusterTopology) {
	t.Helper()
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	cluster := testenv.WaitReady(t, ctx, 2, 2)

	uri, err := url.Parse(testenv.URI())
	require.NoError(t, err)
	params := uri.Query()
	// TODO: https://git.picodata.io/core/drivers/picodata-go/-/work_items/41
	// Remove this default once TLS fallback connects to the selected node.
	if !params.Has("sslmode") {
		params.Set("sslmode", "disable")
		uri.RawQuery = params.Encode()
	}
	config, err := ParseConfig(uri.String())
	require.NoError(t, err)
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	return ctx, config, cluster
}

func newShardRoutingTestClient(t *testing.T, ctx context.Context, config *pgxpool.Config, cluster *topology.ClusterTopology, opts ...PoolOption) (*Client, *recordingBalanceStrategy) {
	t.Helper()
	strategy := &recordingBalanceStrategy{}
	options := []PoolOption{WithBalanceStrategy(strategy), WithTopologySource(
		topologySourceFunc(func(context.Context) (*topology.ClusterTopology, error) { return cluster, nil }),
	)}
	client, err := NewWithConfig(ctx, config, append(options, opts...)...)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client, strategy
}

func createShardRoutingTestTable(t *testing.T, ctx context.Context, client *Client, table, column string) {
	t.Helper()
	_, err := client.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, "+column+`) DISTRIBUTED BY (id) IN TIER "default"`)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, err := client.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+table)
		assert.NoError(t, err)
	})
}

// TestShardAwareRouting starts with an uncached INSERT, then reuses its SQL
// with new keys. The first call balances and subsequent calls target the
// bucket masters.
func TestShardAwareRouting(t *testing.T) {
	ctx, config, cluster := shardRoutingTestSetup(t)
	var destinations []string
	config.PrepareConn = func(_ context.Context, conn *pgx.Conn) (bool, error) {
		destinations = append(destinations, conn.PgConn().Conn().RemoteAddr().String())
		return true, nil
	}
	client, strategy := newShardRoutingTestClient(t, ctx, config, cluster)
	const table = "shard_aware_items"
	createShardRoutingTestTable(t, ctx, client, table, "name TEXT")

	type item struct {
		ID       int64
		Name     string
		BucketID uint64
	}
	const insertSQL = "INSERT INTO " + table + " (name, id) VALUES ($1, $2)"
	// Keys 2 and 3 fall on opposite halves of a 3000-bucket tier.
	// Read the actual bucket IDs from Picodata to verify their destinations.
	names := []string{"first", "second", "third"}
	calls, start := strategy.calls, len(destinations)
	for i, name := range names {
		_, err := client.ExecShardAware(ctx, insertSQL, name, int64(i+1))
		require.NoError(t, err)
		require.Equal(t, calls+1, strategy.calls, "balance calls after INSERT for id %d", i+1)
		require.Len(t, destinations, start+i+1, "acquisitions after INSERT for id %d", i+1)
	}
	insertDestinations := destinations[start:]
	rows, err := client.Query(ctx, "SELECT id, name, bucket_id FROM "+table+" ORDER BY id")
	require.NoError(t, err)
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[item])
	require.NoError(t, err)
	require.Len(t, items, len(names))
	for i, row := range items {
		require.Equal(t, int64(i+1), row.ID)
		assert.Equal(t, names[i], row.Name)
	}
	ranges := cluster.BucketRanges["default"]
	for i, row := range items[1:] {
		owner := slices.IndexFunc(ranges, func(r topology.BucketRange) bool {
			return r.Start <= row.BucketID && row.BucketID <= r.End
		})
		require.NotEqual(t, -1, owner, "bucket %d must be present in the topology", row.BucketID)
		masterID := cluster.Replicasets[ranges[owner].ReplicasetID].CurrentMasterID
		require.Contains(t, cluster.Nodes, masterID)
		master := cluster.Nodes[masterID]
		require.Equal(t, topology.StateOnline, master.State)
		masterAddr, err := net.ResolveTCPAddr("tcp", master.Address)
		require.NoError(t, err)
		require.Equal(t, masterAddr.String(), insertDestinations[i+1], "INSERT for id %d", row.ID)
	}
}

// TestShardAwareRoutingIsOptIn proves a warmed INSERT can route directly.
// Exec, Query, QueryRow and SendBatch still balance the same SQL, and all
// six calls insert a row.
func TestShardAwareRoutingIsOptIn(t *testing.T) {
	ctx, config, cluster := shardRoutingTestSetup(t)
	client, strategy := newShardRoutingTestClient(t, ctx, config, cluster)

	const table = "shard_routing_opt_in_items"
	createShardRoutingTestTable(t, ctx, client, table, "name TEXT")

	const insertSQL = "INSERT INTO " + table + " (id, name) VALUES ($1, $2)"
	_, err := client.Exec(ctx, insertSQL, int64(1), "warmup")
	require.NoError(t, err)
	calls := strategy.calls
	_, err = client.ExecShardAware(ctx, insertSQL, int64(2), "targeted")
	require.NoError(t, err)
	require.Equal(t, calls, strategy.calls, "ExecShardAware must bypass balancing for this INSERT")

	_, err = client.Exec(ctx, insertSQL, int64(3), "exec")
	require.NoError(t, err)
	require.Equal(t, calls+1, strategy.calls, "Exec must balance")

	rows, err := client.Query(ctx, insertSQL, int64(4), "query")
	require.NoError(t, err)
	rows.Close()
	require.NoError(t, rows.Err())
	require.Equal(t, calls+2, strategy.calls, "Query must balance")

	// An INSERT without RETURNING executes but gives QueryRow no row to scan.
	require.ErrorIs(t, client.QueryRow(ctx, insertSQL, int64(5), "query row").Scan(), pgx.ErrNoRows)
	require.Equal(t, calls+3, strategy.calls, "QueryRow must balance")

	batch := &pgx.Batch{}
	batch.Queue(insertSQL, int64(6), "batch")
	results := client.SendBatch(ctx, batch)
	_, err = results.Exec()
	require.NoError(t, results.Close())
	require.NoError(t, err)
	require.Equal(t, calls+4, strategy.calls, "SendBatch must balance")

	var count int64
	require.NoError(t, client.QueryRow(ctx, "SELECT COUNT(*) FROM "+table).Scan(&count))
	assert.EqualValues(t, 6, count)
}

// TestExecShardAwareMissingMasterPool keeps the bucket master online
// but filters its tier out of the client's pools. With the INSERT metadata
// already cached, ExecShardAware must balance and write the row.
func TestExecShardAwareMissingMasterPool(t *testing.T) {
	ctx, config, cluster := shardRoutingTestSetup(t)
	require.Positive(t, cluster.BucketCounts["default"])

	const table = "shard_routing_missing_master"
	const insertSQL = "INSERT INTO " + table + " (id, name) VALUES ($1, $2)"
	notices := observeQueryMetadata(config)
	client, strategy := newShardRoutingTestClient(t, ctx, config, cluster, WithForbiddenTiers("default"))

	createShardRoutingTestTable(t, ctx, client, table, "name TEXT")

	_, err := client.Exec(ctx, insertSQL, int64(1), "warmup")
	require.NoError(t, err)
	tier := "default"
	require.Contains(t, notices[insertSQL], preparedStatementMetadata{
		Query: insertSQL, Tier: &tier, DKMeta: []bucket.KeyParameter{{Index: 1, OID: pgtype.Int8OID}},
	}, "Picodata must describe the distribution key before fallback")
	calls := strategy.calls
	_, err = client.ExecShardAware(ctx, insertSQL, int64(2), "fallback")
	require.NoError(t, err)
	require.Equal(t, calls+1, strategy.calls)

	var name string
	require.NoError(t, client.QueryRow(ctx, "SELECT name FROM "+table+" WHERE id = $1", int64(2)).Scan(&name))
	assert.Equal(t, "fallback", name)
}

// TestExecShardAwareQueryOption proves a cached INSERT routes
// directly, then passes an explicit CacheStatement option to the same SQL.
// The option must cause balancing and the INSERT must still succeed.
func TestExecShardAwareQueryOption(t *testing.T) {
	ctx, config, cluster := shardRoutingTestSetup(t)
	client, strategy := newShardRoutingTestClient(t, ctx, config, cluster)

	const table = "shard_routing_query_option"
	const insertSQL = "INSERT INTO " + table + " (value, id) VALUES ($1, $2)"
	createShardRoutingTestTable(t, ctx, client, table, "value INTEGER")

	_, err := client.Exec(ctx, insertSQL, int64(100), int64(1))
	require.NoError(t, err)
	calls := strategy.calls
	_, err = client.ExecShardAware(ctx, insertSQL, int64(200), int64(2))
	require.NoError(t, err)
	require.Equal(t, calls, strategy.calls, "the INSERT without options must route directly")

	// If the option shifts argument indexing, the first value still encodes as the intended key.
	tag, err := client.ExecShardAware(ctx, insertSQL, pgx.QueryExecModeCacheStatement, int64(3), int64(3))
	require.NoError(t, err)
	assert.EqualValues(t, 1, tag.RowsAffected())
	require.Equal(t, calls+1, strategy.calls, "the explicit query option must cause balancing")
}

// TestExecShardAwareDoesNotRetrySQLError first proves the INSERT routes
// directly, then repeats the primary key. The duplicate-key error must return
// after one acquisition without balancing, and the original row must survive.
func TestExecShardAwareDoesNotRetrySQLError(t *testing.T) {
	ctx, config, cluster := shardRoutingTestSetup(t)
	var acquisitions int
	config.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		acquisitions++
		return true, nil
	}
	client, strategy := newShardRoutingTestClient(t, ctx, config, cluster)

	const table = "shard_routing_duplicate_key"
	const insertSQL = "INSERT INTO " + table + " (id, name) VALUES ($1, $2)"
	createShardRoutingTestTable(t, ctx, client, table, "name TEXT")

	_, err := client.Exec(ctx, insertSQL, int64(1), "warmup")
	require.NoError(t, err)
	calls, acquired := strategy.calls, acquisitions
	_, err = client.ExecShardAware(ctx, insertSQL, int64(2), "targeted")
	require.NoError(t, err)
	require.Equal(t, calls, strategy.calls, "the INSERT must route directly before testing a duplicate key")
	require.Equal(t, acquired+1, acquisitions)

	acquired = acquisitions
	_, err = client.ExecShardAware(ctx, insertSQL, int64(2), "duplicate")
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Regexp(t, "(?i)duplicate key", pgErr.Message)
	require.Equal(t, calls, strategy.calls, "the SQL error must not trigger balancing")
	require.Equal(t, acquired+1, acquisitions, "the SQL error must not trigger another acquisition")

	rows, err := client.Query(ctx, "SELECT name FROM "+table+" WHERE id = $1", int64(2))
	require.NoError(t, err)
	name, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Equal(t, "targeted", name)

	calls = strategy.calls
	_, err = client.ExecShardAware(ctx, insertSQL, int64(3), "after error")
	require.NoError(t, err)
	require.Equal(t, calls, strategy.calls)
}
