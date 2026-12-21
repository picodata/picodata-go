package picodata

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"testing"
	"time"

	"git.picodata.io/core/drivers/picodata-go/v2/bucket"
	"git.picodata.io/core/drivers/picodata-go/v2/internal/testenv"
	"git.picodata.io/core/drivers/picodata-go/v2/topology"
	"git.picodata.io/core/drivers/picodata-go/v2/topology/source/static"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type topologySourceFunc func(context.Context) (*topology.ClusterTopology, error)

func (f topologySourceFunc) Fetch(ctx context.Context) (*topology.ClusterTopology, error) {
	return f(ctx)
}

func newMetadataTestClient(t *testing.T, config *pgxpool.Config, table string) (context.Context, *Client, *pgx.Conn) {
	t.Helper()
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	testenv.WaitReady(t, ctx, 1, 1)

	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	address := net.JoinHostPort(config.ConnConfig.Host, fmt.Sprint(config.ConnConfig.Port))
	client, err := NewWithConfig(ctx, config, WithTopologySource(static.New([]string{address})), WithMaxConnPerInstance(1))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	ddl, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ddl.Close(context.Background())) })
	_, err = ddl.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id)")
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		_, err := ddl.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+table)
		assert.NoError(t, err)
	})

	return ctx, client, ddl
}

func observeQueryMetadata(config *pgxpool.Config) map[string][]preparedStatementMetadata {
	notices := make(map[string][]preparedStatementMetadata)
	config.ConnConfig.OnNotice = func(_ *pgconn.PgConn, notice *pgconn.Notice) {
		if metadata, ok := parseQueryMetadataNotice(notice.Message); ok {
			notices[metadata.Query] = append(notices[metadata.Query], metadata)
		}
	}
	return notices
}

// TestClientConfigureMetadataNotices checks that client construction enables
// metadata and invalidation, preserves both sources of user notice callbacks,
// and propagates an error from the user's BeforeConnect hook.
func TestClientConfigureMetadataNotices(t *testing.T) {
	for _, source := range []string{"Config", "BeforeConnect"} {
		t.Run(source, func(t *testing.T) {
			config := newMockConfig("127.0.0.1", 5432)
			conn := &pgconn.PgConn{}
			var notices []*pgconn.Notice
			handler := func(gotConn *pgconn.PgConn, notice *pgconn.Notice) {
				assert.Same(t, conn, gotConn)
				notices = append(notices, notice)
			}
			if source == "Config" {
				config.ConnConfig.OnNotice = handler
			}
			var beforeCalls int
			config.BeforeConnect = func(_ context.Context, cfg *pgx.ConnConfig) error {
				beforeCalls++
				cfg.RuntimeParams["application_name"] = "metadata-test"
				if source == "BeforeConnect" {
					cfg.OnNotice = handler
				}
				return nil
			}
			client, err := NewWithConfig(context.Background(), config, WithTopologySource(static.New([]string{"127.0.0.1:5432"})))
			require.NoError(t, err)
			t.Cleanup(client.Close)
			configured := client.Config()
			require.NoError(t, configured.BeforeConnect(context.Background(), configured.ConnConfig))
			assert.Equal(t, 1, beforeCalls)
			assert.Equal(t, "metadata-test", configured.ConnConfig.RuntimeParams["application_name"])
			assert.Equal(t, "true", configured.ConnConfig.RuntimeParams["pico_query_metadata"])
			assert.Equal(t, "true", configured.ConnConfig.RuntimeParams["pico_stmt_invalidation"])
			assert.NotContains(t, config.ConnConfig.RuntimeParams, "pico_query_metadata")

			require.NotNil(t, configured.ConnConfig.OnNotice)
			for i, notice := range []*pgconn.Notice{
				{Message: `{"query":"INSERT INTO accounts VALUES ($1)","tier":"default","dk_meta":[[1,20]]}`},
				{Message: `{"query":"SELECT id FROM accounts","tier":"default","dk_meta":[]}`},
				{Message: `relation "accounts" already exists, skipping`},
			} {
				configured.ConnConfig.OnNotice(conn, notice)
				require.Len(t, notices, i+1)
				assert.Same(t, notice, notices[i])
			}
		})
	}

	t.Run("BeforeConnectError", func(t *testing.T) {
		config := newMockConfig("127.0.0.1", 5432)
		wantErr := errors.New("user connection setup failed")
		config.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return wantErr }
		client, err := NewWithConfig(context.Background(), config, WithTopologySource(static.New([]string{"127.0.0.1:5432"})))
		require.NoError(t, err)
		t.Cleanup(client.Close)
		configured := client.Config()
		assert.Same(t, wantErr, configured.BeforeConnect(context.Background(), configured.ConnConfig))
	})
}

// TestClientQueryMetadataInvalidation warms two INSERTs and recreates one table.
// The stale statement returns 42999. Only that INSERT loses direct routing
// while it refreshes metadata on the same connection.
func TestClientQueryMetadataInvalidation(t *testing.T) {
	const (
		tableA = "metadata_accounts"
		tableB = "metadata_orders"
		sqlA   = "INSERT INTO " + tableA + " (id) VALUES ($1)"
		sqlB   = "INSERT INTO " + tableB + " (id) VALUES ($1)"
	)
	ctx, config, cluster := shardRoutingTestSetup(t)
	notices := observeQueryMetadata(config)
	var acquired *pgx.Conn
	config.PrepareConn = func(_ context.Context, conn *pgx.Conn) (bool, error) {
		acquired = conn
		return true, nil
	}
	client, strategy := newShardRoutingTestClient(t, ctx, config, cluster, WithMaxConnPerInstance(1))
	createShardRoutingTestTable(t, ctx, client, tableA, "name TEXT")
	createShardRoutingTestTable(t, ctx, client, tableB, "name TEXT")
	_, err := client.Exec(ctx, sqlA, int64(1))
	require.NoError(t, err)
	physical := acquired
	require.NotNil(t, physical)
	_, err = client.Exec(ctx, sqlB, int64(1))
	require.NoError(t, err)
	tier := "default"
	wantA := preparedStatementMetadata{Query: sqlA, Tier: &tier, DKMeta: []bucket.KeyParameter{{Index: 1, OID: pgtype.Int8OID}}}
	wantB := preparedStatementMetadata{Query: sqlB, Tier: &tier, DKMeta: []bucket.KeyParameter{{Index: 1, OID: pgtype.Int8OID}}}
	require.Equal(t, []preparedStatementMetadata{wantA}, notices[sqlA])
	require.Equal(t, []preparedStatementMetadata{wantB}, notices[sqlB])

	// Recreating A changes its schema version while keeping the SQL valid.
	ddl, err := pgx.ConnectConfig(ctx, config.ConnConfig)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ddl.Close(context.Background())) })
	_, err = ddl.Exec(ctx, "DROP TABLE "+tableA)
	require.NoError(t, err)
	_, err = ddl.Exec(ctx, "CREATE TABLE "+tableA+` (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id) IN TIER "default"`)
	require.NoError(t, err)
	acquired = nil
	_, err = client.Exec(ctx, sqlA, int64(2))
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "42999", pgErr.Code)
	require.Same(t, physical, acquired, "the invalidated statement must execute on the original connection")

	calls := strategy.calls
	acquired = nil
	_, err = client.ExecShardAware(ctx, sqlA, int64(2))
	require.NoError(t, err)
	require.Equal(t, calls+1, strategy.calls, "the evicted metadata must cause balancing")
	assert.Same(t, physical, acquired, "recovery must not depend on reconnecting")
	assert.Equal(t, []preparedStatementMetadata{wantA, wantA}, notices[sqlA])

	// The same key in B proves the bucket was routable while A refreshed its metadata.
	_, err = client.ExecShardAware(ctx, sqlB, int64(2))
	require.NoError(t, err)
	assert.Equal(t, calls+1, strategy.calls, "the unrelated statement must still route directly")
	_, err = client.ExecShardAware(ctx, sqlA, int64(3))
	require.NoError(t, err)
	assert.Equal(t, calls+1, strategy.calls, "the refreshed statement must route directly again")
}

func TestClientQueryRowStatementCacheRecovery(t *testing.T) {
	config, err := ParseConfig(testenv.URI())
	require.NoError(t, err)
	var acquired *pgx.Conn
	config.PrepareConn = func(_ context.Context, conn *pgx.Conn) (bool, error) {
		acquired = conn
		return true, nil
	}
	const table = "query_items"
	const sql = "SELECT id FROM " + table + " WHERE id = $1"
	ctx, client, ddl := newMetadataTestClient(t, config, table)

	_, err = ddl.Exec(ctx, "INSERT INTO "+table+" (id) VALUES (1)")
	require.NoError(t, err)
	var got int64
	require.NoError(t, client.QueryRow(ctx, sql, int64(1)).Scan(&got))
	assert.EqualValues(t, 1, got)
	physical := acquired
	require.NotNil(t, physical)

	_, err = ddl.Exec(ctx, "DROP TABLE "+table)
	require.NoError(t, err)
	_, err = ddl.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id)")
	require.NoError(t, err)
	_, err = ddl.Exec(ctx, "INSERT INTO "+table+" (id) VALUES (2)")
	require.NoError(t, err)

	acquired = nil
	err = client.QueryRow(ctx, sql, int64(2)).Scan(&got)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, "42999", pgErr.Code)
	assert.Same(t, physical, acquired, "the invalidated statement must use the original connection")

	acquired = nil
	require.NoError(t, client.QueryRow(ctx, sql, int64(2)).Scan(&got))
	assert.EqualValues(t, 2, got)
	assert.Same(t, physical, acquired, "recovery must not depend on reconnecting")
}

func TestClientSendBatchStatementCacheRecovery(t *testing.T) {
	config, err := ParseConfig(testenv.URI())
	require.NoError(t, err)
	var acquired *pgx.Conn
	config.PrepareConn = func(_ context.Context, conn *pgx.Conn) (bool, error) {
		acquired = conn
		return true, nil
	}
	const table = "batch_items"
	const sql = "INSERT INTO " + table + " (id) VALUES ($1)"
	ctx, client, ddl := newMetadataTestClient(t, config, table)

	batch := &pgx.Batch{}
	batch.Queue(sql, int64(1))
	results := client.SendBatch(ctx, batch)
	_, err = results.Exec()
	require.NoError(t, results.Close())
	require.NoError(t, err)
	physical := acquired
	require.NotNil(t, physical)

	_, err = ddl.Exec(ctx, "DROP TABLE "+table)
	require.NoError(t, err)
	_, err = ddl.Exec(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY, name TEXT) DISTRIBUTED BY (id)")
	require.NoError(t, err)

	acquired = nil
	batch = &pgx.Batch{}
	batch.Queue(sql, int64(2))
	results = client.SendBatch(ctx, batch)
	_, err = results.Exec()
	_ = results.Close()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, "42999", pgErr.Code)
	assert.Same(t, physical, acquired, "the invalidated statement must use the original connection")

	acquired = nil
	batch = &pgx.Batch{}
	batch.Queue(sql, int64(2))
	results = client.SendBatch(ctx, batch)
	_, err = results.Exec()
	require.NoError(t, results.Close())
	require.NoError(t, err)
	assert.Same(t, physical, acquired, "recovery must not depend on reconnecting")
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

// TestPoolNoConnections exercises each query entry point on an empty pool.
// ExecShardAware must return ErrNoConnections for a parameterized INSERT,
// just as ordinary execution reports an unavailable connection.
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

	t.Run("ExecShardAware", func(t *testing.T) {
		config := newMockConfig("127.0.0.1", 5432)
		config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
		p, err := NewWithConfig(ctx, config, WithTopologySource(static.New([]string{"127.0.0.1:5432"})))
		require.NoError(t, err)
		p.Close()
		require.NotPanics(t, func() {
			_, err = p.ExecShardAware(ctx, "INSERT INTO items (id) VALUES ($1)", int64(1))
		})
		assert.ErrorIs(t, err, ErrNoConnections)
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
			assert.Contains(t, full.Nodes, id)
		}
		assert.Equal(t, cluster.Replicasets, full.Replicasets)
		assert.Equal(t, cluster.BucketCounts, full.BucketCounts)

		assert.Subset(t, pooled, allowed)
		assert.Equal(t, len(allowed), client.pm.PoolSize())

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
