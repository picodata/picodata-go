package picodata

import (
	"log/slog"
	"sync/atomic"

	"git.picodata.io/core/drivers/picodata-go/v2/strategies"
	tpm "git.picodata.io/core/drivers/picodata-go/v2/topology"

	"github.com/jackc/pgx/v5/pgxpool"
)

// router selects pools by bucket or through a [strategies.BalanceStrategy].
//
// It is the driver's only topology listener: routing is meaningful only once
// the pools it names are open, and a second listener would give no ordering.
type router struct {
	logger          *slog.Logger
	pm              *poolManager
	balanceStrategy strategies.BalanceStrategy

	// Tier bucket counts, replaced wholesale and immutable after publication.
	bucketCounts atomic.Pointer[map[string]uint64]
}

type routerOption func(*router)

func withRouterLogger(l *slog.Logger) routerOption {
	return func(r *router) {
		r.logger = l.With(slog.String("component", "router"))
	}
}

func withBalanceStrategy(s strategies.BalanceStrategy) routerOption {
	return func(r *router) {
		r.balanceStrategy = s
	}
}

func newRouter(pm *poolManager, opts ...routerOption) *router {
	r := &router{
		logger:          slog.New(slog.DiscardHandler),
		pm:              pm,
		balanceStrategy: strategies.NewRoundRobinStrategy(),
	}
	r.bucketCounts.Store(new(map[string]uint64))

	for _, opt := range opts {
		opt(r)
	}

	return r
}

func (r *router) nextConnection() *pgxpool.Pool {
	conn := r.pm.pick(r.balanceStrategy.Next())

	if conn == nil {
		r.logger.Warn("connection not found in a pool")
	}

	return conn
}

func (r *router) connectionByBucket(tier string, bucketID uint64) *pgxpool.Pool {
	return r.pm.getByBucket(tier, bucketID)
}

func (r *router) bucketCount(tier string) (uint64, bool) {
	count, ok := (*r.bucketCounts.Load())[tier]
	return count, ok
}

// OnTopologyChanged implements [tpm.Listener]. The topology manager delivers
// snapshots to the router serially and in non-decreasing version order.
func (r *router) OnTopologyChanged(snapshot tpm.Snapshot) {
	pools := r.pm.reconcile(snapshot)
	bucketCounts := snapshot.BucketCounts()
	r.bucketCounts.Store(&bucketCounts)

	r.logger.Debug("routing updated",
		slog.Uint64("version", snapshot.Version()),
		slog.Int("pools", pools),
	)
}
