package picodata

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	tpm "git.picodata.io/core/drivers/picodata-go/topology"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRouterConfigureMetadataNotices(t *testing.T) {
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
			pm := newPoolManager(config, 1)
			t.Cleanup(pm.close)
			r := newRouter(pm)
			configured := pm.getConfig()
			require.NoError(t, configured.BeforeConnect(context.Background(), configured.ConnConfig))
			assert.Equal(t, 1, beforeCalls)
			assert.Equal(t, "metadata-test", configured.ConnConfig.RuntimeParams["application_name"])
			assert.Equal(t, "true", configured.ConnConfig.RuntimeParams["pico_query_metadata"])
			assert.Equal(t, "true", configured.ConnConfig.RuntimeParams["pico_stmt_invalidation"])
			assert.NotContains(t, config.ConnConfig.RuntimeParams, "pico_query_metadata")

			require.NotNil(t, configured.ConnConfig.OnNotice)
			for i, notice := range []*pgconn.Notice{
				{Message: `{"query":"INSERT INTO accounts VALUES ($1)","tier":"default","dk_meta":[[1,20]]}`},
				{Message: `relation "accounts" already exists, skipping`},
			} {
				configured.ConnConfig.OnNotice(conn, notice)
				require.Len(t, notices, i+1)
				assert.Same(t, notice, notices[i])
			}
			_, ok := r.metadata.Get("INSERT INTO accounts VALUES ($1)")
			assert.True(t, ok)
		})
	}

	t.Run("BeforeConnectError", func(t *testing.T) {
		config := newMockConfig("127.0.0.1", 5432)
		wantErr := errors.New("user connection setup failed")
		config.BeforeConnect = func(context.Context, *pgx.ConnConfig) error { return wantErr }
		pm := newPoolManager(config, 1)
		t.Cleanup(pm.close)
		newRouter(pm)
		configured := pm.getConfig()
		assert.Same(t, wantErr, configured.BeforeConnect(context.Background(), configured.ConnConfig))
	})
}

func TestRouterOnQueryError(t *testing.T) {
	for _, tt := range []struct {
		name  string
		err   error
		evict bool
	}{
		{"Success", nil, false},
		{"OrdinaryError", errors.New("query canceled"), false},
		{"OtherSQLState", &pgconn.PgError{Code: "23505"}, false},
		{"Invalidated", &pgconn.PgError{Code: "42999"}, true},
		{"WrappedInvalidated", fmt.Errorf("execution failed: %w", &pgconn.PgError{Code: "42999"}), true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newRouter(newTestPoolManager(t))
			a := preparedStatementMetadata{Query: "INSERT INTO accounts VALUES ($1)"}
			b := preparedStatementMetadata{Query: "INSERT INTO orders VALUES ($1)"}
			r.metadata.Set(a)
			r.metadata.Set(b)
			r.onQueryError(a.Query, tt.err)

			_, ok := r.metadata.Get(a.Query)
			assert.Equal(t, !tt.evict, ok)
			_, ok = r.metadata.Get(b.Query)
			assert.True(t, ok)
		})
	}
}

// staleIndexStrategy always returns an index that is out of range for the
// current pool count.
type staleIndexStrategy struct{ index uint64 }

func (s staleIndexStrategy) Next() uint64 {
	return s.index
}

func (s staleIndexStrategy) Type() string {
	return "StaleIndex"
}

func TestRouter(t *testing.T) {
	t.Run("NextConnection", func(t *testing.T) {
		pm := newTestPoolManager(t)
		pm.reconcile(snapshot(1,
			node("uuid-1", "127.0.0.1:5432"),
			node("uuid-2", "127.0.0.1:5433"),
			node("uuid-3", "127.0.0.1:5434"),
		))
		pools := rotation(pm)

		r := newRouter(pm)

		// RoundRobin from a seeded offset: the cycle holds, the start does not.
		// By identity: assert.Equal deep-walks pgxpool internals.
		seen := map[*pgxpool.Pool]int{}
		for range 3 {
			seen[r.nextConnection()]++
		}

		require.Len(t, seen, 3, "a full cycle must visit every pool exactly once")
		for _, inst := range pools {
			assert.Equal(t, 1, seen[inst.pool])
		}
	})

	t.Run("StaleIndexFromShrunkPool", func(t *testing.T) {
		pm := newTestPoolManager(t)
		pm.reconcile(snapshot(1,
			node("uuid-1", "127.0.0.1:5432"),
			node("uuid-2", "127.0.0.1:5433"),
		))
		pools := rotation(pm)
		pool1 := pools[0].pool

		// randomStrategy.Next can return an index reduced against a pool count
		// that no longer holds.
		r := newRouter(pm, withBalanceStrategy(staleIndexStrategy{index: 4}))

		conn := r.nextConnection()
		assert.NotNil(t, conn, "a stale index must not fail a query while pools are alive")
		assert.Same(t, pool1, conn, "index 4 wraps to 4 %% 2 == 0")
	})

	t.Run("IndexEqualToPoolCountWraps", func(t *testing.T) {
		pm := newTestPoolManager(t)
		pm.reconcile(snapshot(1,
			node("uuid-1", "127.0.0.1:5432"),
			node("uuid-2", "127.0.0.1:5433"),
		))
		pools := rotation(pm)

		// pick reduces only out-of-range indexes, and size is the boundary.
		r := newRouter(pm, withBalanceStrategy(staleIndexStrategy{index: 2}))

		assert.Same(t, pools[0].pool, r.nextConnection(), "index 2 wraps to 2 %% 2 == 0")
	})

	t.Run("NoPoolsRouteToNothing", func(t *testing.T) {
		var warned int
		r := newRouter(newTestPoolManager(t), withRouterLogger(slog.New(recordHandler{
			onRecord: func(msg string) {
				if msg == "connection not found in a pool" {
					warned++
				}
			},
		})))

		assert.Nil(t, r.nextConnection(), "an empty rotation has nothing to route to")
		assert.Equal(t, 1, warned, "the caller gets nil, the operator gets a reason")
	})

	t.Run("ARoutedQueryIsNotWarnedAbout", func(t *testing.T) {
		pm := newTestPoolManager(t)
		pm.reconcile(snapshot(1, node("uuid-1", "127.0.0.1:5432")))

		var warned int
		r := newRouter(pm, withRouterLogger(slog.New(recordHandler{
			onRecord: func(msg string) {
				if msg == "connection not found in a pool" {
					warned++
				}
			},
		})))

		assert.NotNil(t, r.nextConnection())
		assert.Equal(t, 0, warned)
	})

	t.Run("NextConnectionConcurrent", func(t *testing.T) {
		pm := newTestPoolManager(t)
		pm.reconcile(snapshot(1,
			node("uuid-1", "127.0.0.1:5432"),
			node("uuid-2", "127.0.0.1:5433"),
			node("uuid-3", "127.0.0.1:5434"),
		))
		r := newRouter(pm)

		wg := sync.WaitGroup{}

		wg.Add(200)
		for range 200 {
			go func() {
				defer wg.Done()
				assert.NotNil(t, r.nextConnection())
			}()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()

			r.OnTopologyChanged(snapshot(2,
				node("uuid-1", "127.0.0.1:5432"),
				node("uuid-2", "127.0.0.1:5433"),
				node("uuid-3", "127.0.0.1:5434", tpm.StateOffline),
			))
			r.OnTopologyChanged(snapshot(3,
				node("uuid-1", "127.0.0.1:5432"),
				node("uuid-2", "127.0.0.1:5433", tpm.StateOffline),
				node("uuid-3", "127.0.0.1:5434", tpm.StateOffline),
			))
			r.OnTopologyChanged(snapshot(4,
				node("uuid-1", "127.0.0.1:5432", tpm.StateOffline),
				node("uuid-2", "127.0.0.1:5433", tpm.StateOffline),
				node("uuid-3", "127.0.0.1:5434"),
			))
		}()

		wg.Wait()

		require.Len(t, *pm.instances.Load(), 1)
		assert.Equal(t, "uuid-3", (*pm.instances.Load())[0].uuid, "the re-added pool is the only survivor")
		assert.Equal(t, 1, pm.PoolSize())
	})
}
