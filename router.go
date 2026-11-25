package picodata

import (
	"context"
	"log/slog"

	"git.picodata.io/core/drivers/picodata-go/strategies"
	tpm "git.picodata.io/core/drivers/picodata-go/topology"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// router picks which pool serves the next query, according to a
// [strategies.BalanceStrategy].
//
// It is the driver's only topology listener: routing is meaningful only once
// the pools it names are open, and a second listener would give no ordering.
type router struct {
	logger          *slog.Logger
	pm              *poolManager
	balanceStrategy strategies.BalanceStrategy
	metadata        *queryMetadataCache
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
		metadata:        newQueryMetadataCache(defaultQueryMetadataCapacity),
	}

	for _, opt := range opts {
		opt(r)
	}

	r.configureMetadataNotices()

	return r
}

// configureMetadataNotices runs before any pools open. Callbacks capture only
// the cache so the pool manager does not retain the router.
func (r *router) configureMetadataNotices() {
	metadata := r.metadata
	beforeConnect := r.pm.config.BeforeConnect
	r.pm.config.BeforeConnect = func(ctx context.Context, config *pgx.ConnConfig) error {
		if beforeConnect != nil {
			if err := beforeConnect(ctx, config); err != nil {
				return err
			}
		}

		if config.RuntimeParams == nil {
			config.RuntimeParams = make(map[string]string)
		}

		// Ask Picodata to send query metadata in a NOTICE when it parses a query.
		config.RuntimeParams["pico_query_metadata"] = "true"

		// Ask Picodata to return SQLSTATE 42999 when a schema change invalidates
		// a prepared statement, so the driver can evict the query's metadata.
		config.RuntimeParams["pico_stmt_invalidation"] = "true"

		onNotice := config.OnNotice
		config.OnNotice = func(conn *pgconn.PgConn, notice *pgconn.Notice) {
			metadata.onMetadataNotice(notice)
			if onNotice != nil {
				onNotice(conn, notice)
			}
		}

		return nil
	}
}

func (r *router) onQueryError(sql string, err error) {
	if isStmtInvalidatedError(err) {
		r.metadata.Evict(sql)
	}
}

func (r *router) nextConnection() *pgxpool.Pool {
	conn := r.pm.pick(r.balanceStrategy.Next())

	if conn == nil {
		r.logger.Warn("connection not found in a pool")
	}

	return conn
}

// OnTopologyChanged implements [tpm.Listener].
func (r *router) OnTopologyChanged(snapshot tpm.Snapshot) {
	pools := r.pm.reconcile(snapshot)

	r.logger.Debug("routing updated",
		slog.Uint64("version", snapshot.Version()),
		slog.Int("pools", pools),
	)
}
