package picodata

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"testing"
	"time"

	"git.picodata.io/core/drivers/picodata-go/bucket"
	"git.picodata.io/core/drivers/picodata-go/internal/testenv"
	"git.picodata.io/core/drivers/picodata-go/topology"
	"git.picodata.io/core/drivers/picodata-go/topology/source/static"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type topologySourceFunc func(context.Context) (*topology.ClusterTopology, error)

func (f topologySourceFunc) Fetch(ctx context.Context) (*topology.ClusterTopology, error) {
	return f(ctx)
}

func newMetadataTestClient(t *testing.T, tables ...string) (context.Context, *Client, *pgx.Conn) {
	t.Helper()
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	testenv.WaitReady(t, ctx, 1, 1)

	config, err := ParseConfig(testenv.URI())
	require.NoError(t, err)
	address := net.JoinHostPort(config.ConnConfig.Host, fmt.Sprint(config.ConnConfig.Port))
	client, err := NewWithConfig(ctx, config, WithTopologySource(static.New([]string{address})), WithMaxConnPerInstance(1))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	// Recovery checks require all user queries to share one pool connection.
	pools := rotation(client.pm)
	require.Len(t, pools, 1)
	require.Equal(t, int32(1), pools[0].pool.Config().MaxConns)
	ddl, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ddl.Close(context.Background())) })
	for _, table := range tables {
		_, err := ddl.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id)")
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			_, err := ddl.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+table)
			assert.NoError(t, err)
		})
	}

	return ctx, client, ddl
}

func TestClientQueryMetadataCollection(t *testing.T) {
	ctx, client, _ := newMetadataTestClient(t, "metadata_items")
	const insertSQL = "INSERT INTO metadata_items (name, id) VALUES ($1, $2)"
	_, ok := client.router.metadata.Get(insertSQL)
	require.False(t, ok)
	tag, err := client.Exec(ctx, insertSQL, "first", int64(1))
	require.NoError(t, err)
	assert.EqualValues(t, 1, tag.RowsAffected())
	tier := "default"
	want := preparedStatementMetadata{
		Query: insertSQL, Tier: &tier,
		DKMeta: []bucket.KeyParameter{{Index: 2, OID: pgtype.Int8OID}},
	}
	metadata, ok := client.router.metadata.Get(insertSQL)
	require.True(t, ok)
	assert.Equal(t, want, metadata)

	_, err = client.Exec(ctx, insertSQL, "second", int64(2))
	require.NoError(t, err)
	_, ok = client.router.metadata.Get(insertSQL)
	require.True(t, ok)

	const readSQL = "SELECT id, name FROM metadata_items ORDER BY id"
	_, ok = client.router.metadata.Get(readSQL)
	require.False(t, ok)
	rows, err := client.Query(ctx, readSQL)
	require.NoError(t, err)
	type item struct {
		ID   int64
		Name string
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[item])
	require.NoError(t, err)
	assert.Equal(t, []item{{ID: 1, Name: "first"}, {ID: 2, Name: "second"}}, items)
	metadata, ok = client.router.metadata.Get(readSQL)
	require.True(t, ok, "an empty distribution key is valid collected metadata")
	assert.Equal(t, preparedStatementMetadata{Query: readSQL, Tier: &tier, DKMeta: []bucket.KeyParameter{}}, metadata)
}

func TestClientQueryMetadataInvalidation(t *testing.T) {
	const (
		tableA = "metadata_accounts"
		tableB = "metadata_orders"
		sqlA   = "INSERT INTO " + tableA + " (id) VALUES ($1)"
		sqlB   = "INSERT INTO " + tableB + " (id) VALUES ($1)"
	)
	ctx, client, ddl := newMetadataTestClient(t, tableA, tableB)
	pool := client.router.nextConnection()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	physical := conn.Conn()
	conn.Release()
	_, err = client.Exec(ctx, sqlA, int64(1))
	require.NoError(t, err)
	_, err = client.Exec(ctx, sqlB, int64(1))
	require.NoError(t, err)
	_, ok := client.router.metadata.Get(sqlA)
	require.True(t, ok)
	_, ok = client.router.metadata.Get(sqlB)
	require.True(t, ok)

	// Recreating A changes its schema version while keeping the SQL valid.
	_, err = ddl.Exec(ctx, "DROP TABLE "+tableA)
	require.NoError(t, err)
	_, err = ddl.Exec(ctx, "CREATE TABLE "+tableA+" (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id)")
	require.NoError(t, err)
	_, err = client.Exec(ctx, sqlA, int64(2))
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, "42999", pgErr.Code)
	_, ok = client.router.metadata.Get(sqlA)
	assert.False(t, ok)
	_, ok = client.router.metadata.Get(sqlB)
	assert.True(t, ok)

	_, err = client.Exec(ctx, sqlA, int64(2))
	require.NoError(t, err)
	metadata, ok := client.router.metadata.Get(sqlA)
	require.True(t, ok)
	tier := "default"
	assert.Equal(t, preparedStatementMetadata{
		Query: sqlA, Tier: &tier,
		DKMeta: []bucket.KeyParameter{{Index: 1, OID: pgtype.Int8OID}},
	}, metadata)
	_, ok = client.router.metadata.Get(sqlB)
	assert.True(t, ok)
	conn, err = pool.Acquire(ctx)
	require.NoError(t, err)
	assert.Same(t, physical, conn.Conn(), "recovery must not depend on reconnecting")
	conn.Release()
}

func TestClientStatementCacheRecovery(t *testing.T) {
	for _, tt := range []struct{ name, table string }{
		{"QueryRow", "query_items"},
		{"SendBatch.Exec", "batch_items"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, client, ddl := newMetadataTestClient(t, tt.table)
			pool := client.router.nextConnection()
			conn, err := pool.Acquire(ctx)
			require.NoError(t, err)
			physical := conn.Conn()
			conn.Release()

			sql := "INSERT INTO " + tt.table + " (id) VALUES ($1)"
			if tt.name == "QueryRow" {
				sql = "SELECT id FROM " + tt.table + " WHERE id = $1"
				_, err = ddl.Exec(ctx, "INSERT INTO "+tt.table+" (id) VALUES (1)")
				require.NoError(t, err)
			}
			run := func(id int64) error {
				if tt.name == "QueryRow" {
					var got int64
					err := client.QueryRow(ctx, sql, id).Scan(&got)
					if err == nil {
						assert.Equal(t, id, got)
					}
					return err
				}
				batch := &pgx.Batch{}
				batch.Queue(sql, id)
				results := client.SendBatch(ctx, batch)
				_, err := results.Exec()
				closeErr := results.Close()
				if err != nil {
					return err
				}
				return closeErr
			}
			require.NoError(t, run(1))
			_, err = ddl.Exec(ctx, "DROP TABLE "+tt.table)
			require.NoError(t, err)
			_, err = ddl.Exec(ctx, "CREATE TABLE "+tt.table+" (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id)")
			require.NoError(t, err)
			if tt.name == "QueryRow" {
				_, err = ddl.Exec(ctx, "INSERT INTO "+tt.table+" (id) VALUES (2)")
				require.NoError(t, err)
			}
			err = run(2)
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			assert.Equal(t, "42999", pgErr.Code)
			require.NoError(t, run(2))
			conn, err = pool.Acquire(ctx)
			require.NoError(t, err)
			assert.Same(t, physical, conn.Conn(), "recovery must not depend on reconnecting")
			conn.Release()
		})
	}
}

type topologyListenerFunc func(topology.Snapshot)

func (f topologyListenerFunc) OnTopologyChanged(snapshot topology.Snapshot) { f(snapshot) }

func TestClientEmptyPoolErrors(t *testing.T) {
	for _, tt := range []struct {
		name      string
		nodes     []topology.NodeInfo
		forbidden []string
		wantError string
	}{
		{"EmptyTopology", nil, nil, "no online nodes discovered"},
		{"OfflineNodesWithFilter", []topology.NodeInfo{
			{ID: "node-1", Tier: "arbiter", State: topology.StateOffline},
			{ID: "node-2", Tier: "default", State: topology.StateOffline},
		}, []string{"arbiter"}, "no online nodes discovered"},
		{
			"NoOnlineNodes",
			[]topology.NodeInfo{node("node-1", "localhost:5432", topology.StateOffline)},
			nil,
			"no online nodes discovered",
		},
		{"AllOnlineNodesFiltered", []topology.NodeInfo{
			{ID: "node-1", Tier: "arbiter", Address: "localhost:5432", State: topology.StateOnline},
			{ID: "node-2", Tier: "default", Address: "localhost:5432", State: topology.StateOffline},
		}, []string{"readonly", "arbiter"}, "no online nodes available after applying filters"},
		{"UnknownStateIsNotAllowedOnline", []topology.NodeInfo{
			{ID: "excluded", Tier: "arbiter", State: topology.StateOnline},
			{ID: "unknown", Tier: "default", Address: "localhost:5432"},
		}, []string{"arbiter"}, "no online nodes available after applying filters"},
		{"PoolCreationFailed", []topology.NodeInfo{
			node("node-1", "invalid-address-1"),
			node("node-2", "invalid-address-2"),
			{ID: "node-3", Tier: "arbiter", Address: "localhost:5432", State: topology.StateOnline},
			node("node-4", "localhost:5432", topology.StateOffline),
		}, []string{"arbiter"}, "failed to open a pool for any allowed online node, see the log for per-node errors"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			config, err := ParseConfig("postgres://localhost:5432")
			require.NoError(t, err)
			source := topologySourceFunc(func(context.Context) (*topology.ClusterTopology, error) {
				return snapshot(1, tt.nodes...).Clone(), nil
			})
			client, err := NewWithConfig(context.Background(), config,
				WithTopologySource(source), WithForbiddenTiers(tt.forbidden...))

			assert.Nil(t, client)
			assert.EqualError(t, err, tt.wantError)
		})
	}
}

func TestTopologyUpdateIntervalIgnoredWhenUpdatesDisabled(t *testing.T) {
	config, err := ParseConfig("postgres://localhost:5432")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// This interval would fail validation if polling were enabled.
	interval := time.Second - time.Nanosecond
	for _, tt := range []struct {
		name     string
		opts     []PoolOption
		disabled bool
	}{
		{"UpdatesEnabled", []PoolOption{WithTopologyUpdateInterval(interval)}, false},
		{"DisableFirst", []PoolOption{WithDisableTopologyUpdate(), WithTopologyUpdateInterval(interval)}, true},
		{"DisableLast", []PoolOption{WithTopologyUpdateInterval(interval), WithDisableTopologyUpdate()}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, err := NewWithConfig(ctx, config, tt.opts...)
			assert.Nil(t, client)
			if tt.disabled {
				assert.ErrorIs(t, err, context.Canceled)
			} else {
				assert.EqualError(t, err, "topology update interval must be at least one second")
			}
		})
	}
}

func TestPoolNoConnections(t *testing.T) {
	ctx := context.Background()

	t.Run("Query", func(t *testing.T) {
		p := newEmptyPool(t)
		var (
			rows pgx.Rows
			err  error
		)
		require.NotPanics(t, func() {
			rows, err = p.Query(ctx, "SELECT 1")
		})
		assert.Nil(t, rows)
		assert.Error(t, err)
	})

	t.Run("QueryRow", func(t *testing.T) {
		p := newEmptyPool(t)
		var err error
		require.NotPanics(t, func() {
			row := p.QueryRow(ctx, "SELECT 1")
			var v int
			err = row.Scan(&v)
		})
		assert.Error(t, err)
	})

	t.Run("Exec", func(t *testing.T) {
		p := newEmptyPool(t)
		var err error
		require.NotPanics(t, func() {
			_, err = p.Exec(ctx, "SELECT 1")
		})
		assert.Error(t, err)
	})

	t.Run("SendBatch", func(t *testing.T) {
		p := newEmptyPool(t)
		batch := &pgx.Batch{}
		var results pgx.BatchResults
		require.NotPanics(t, func() {
			results = p.SendBatch(ctx, batch)
		})
		require.NotNil(t, results)
		assert.Error(t, results.Close())
	})
}

func TestClientForbiddenTiers(t *testing.T) {
	testenv.RequireCluster(t)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// The pool is built from the first topology snapshot, so both tiers have to
	// be online before any of this can be asserted on.
	cluster := testenv.WaitReady(t, ctx, 2, 2)

	t.Run("WithoutFilterEveryTierIsPooled", func(t *testing.T) {
		client, err := New(ctx, testenv.URI())
		require.NoError(t, err)
		defer client.Close()

		arbiters := tierNodeIDs(t, cluster, "arbiter")
		require.NotEmpty(t, arbiters, "the test cluster must expose an arbiter tier")

		assert.Subset(t, uuidsOf(*client.pm.instances.Load()), arbiters)
	})

	t.Run("ForbiddenTierIsNotPooled", func(t *testing.T) {
		arbiters := tierNodeIDs(t, cluster, "arbiter")
		allowed := tierNodeIDs(t, cluster, "default")

		// The test cluster contains both tiers, but the pool must exclude arbiters.
		require.NotEmpty(t, arbiters, "the test cluster must expose an arbiter tier")
		require.NotEmpty(t, allowed)

		// Discovery may connect to a forbidden tier even though user pools may not.
		uri, err := url.Parse(testenv.URI())
		require.NoError(t, err)
		uri.Host = cluster.Nodes[arbiters[0]].Address
		client, err := New(ctx, uri.String(), WithForbiddenTiers("arbiter"))
		require.NoError(t, err)
		defer client.Close()

		pooled := uuidsOf(*client.pm.instances.Load())
		snapshots := make(chan topology.Snapshot, 1)
		client.tpm.AddListener(topologyListenerFunc(func(snapshot topology.Snapshot) {
			select {
			case snapshots <- snapshot:
			default:
			}
		}))
		full := (<-snapshots).Clone()

		// Not NotSubset: that passes as soon as one arbiter is missing, and
		// every one of them has to be absent.
		for _, id := range arbiters {
			assert.NotContains(t, pooled, id)
			assert.Nil(t, client.pm.getByUUID(id))
			assert.Contains(t, full.Nodes, id)
		}
		assert.Equal(t, cluster.Replicasets, full.Replicasets)
		assert.Equal(t, cluster.BucketCounts, full.BucketCounts)

		assert.Subset(t, pooled, allowed)
		assert.Equal(t, len(allowed), client.pm.PoolSize())
		assert.NotNil(t, client.pm.getByUUID(allowed[0]))

		var one int
		require.NoError(t, client.QueryRow(ctx, "SELECT 1").Scan(&one))
		assert.Equal(t, 1, one)
	})

	t.Run("EveryTierForbiddenFailsFast", func(t *testing.T) {
		client, err := New(ctx, testenv.URI(), WithForbiddenTiers("default", "arbiter"))

		require.Error(t, err)
		assert.Nil(t, client)
		assert.EqualError(t, err, "no online nodes available after applying filters")
	})

	t.Run("RepeatedForbiddenTierOptionsAccumulate", func(t *testing.T) {
		// Each option adds tiers to exclude rather than replacing the earlier ones.
		client, err := New(ctx, testenv.URI(), WithForbiddenTiers("default"), WithForbiddenTiers("arbiter"))

		require.Error(t, err)
		assert.Nil(t, client)
		assert.EqualError(t, err, "no online nodes available after applying filters")
	})
}
