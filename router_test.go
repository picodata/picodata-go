package picodata

import (
	"log/slog"
	"sync"
	"testing"

	tpm "git.picodata.io/core/drivers/picodata-go/v2/topology"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBucketCounts applies successive topology snapshots to the router.
// Each snapshot replaces the prior counts, including when a tier disappears
// or the new snapshot has no bucket metadata.
func TestBucketCounts(t *testing.T) {
	r := newRouter(newTestPoolManager(t))
	checkCount := func(tier string, wantCount uint64, wantOK bool) {
		t.Helper()
		count, ok := r.bucketCount(tier)
		assert.Equal(t, wantOK, ok, "tier %q", tier)
		assert.Equal(t, wantCount, count, "tier %q", tier)
	}
	checkCount("default", 0, false)

	current := snapshot(2)
	current.ClusterTopology.BucketCounts = map[string]uint64{"default": 3000, "arbiter": 2000}
	r.OnTopologyChanged(current)
	checkCount("default", 3000, true)
	checkCount("arbiter", 2000, true)
	checkCount("unknown", 0, false)

	next := snapshot(3)
	next.ClusterTopology.BucketCounts = map[string]uint64{"default": 3000}
	r.OnTopologyChanged(next)
	checkCount("default", 3000, true)
	checkCount("arbiter", 0, false)

	r.OnTopologyChanged(snapshot(4))
	checkCount("default", 0, false)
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
