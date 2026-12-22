package picodata

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	"git.picodata.io/core/drivers/picodata-go/v2/internal/filter"
	tpm "git.picodata.io/core/drivers/picodata-go/v2/topology"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// instance holds a connection pool and bucket ranges
// for which the instance is the current master.
type instance struct {
	uuid         string
	addr         string
	pool         *pgxpool.Pool
	bucketRanges map[string][]tpm.BucketRange
}

type poolManager struct {
	logger                *slog.Logger
	config                *pgxpool.Config
	connectionPerInstance int32
	filters               []filter.Filter // combined with logical AND; fixed at construction

	// Rotation the balance strategies index into, replaced wholesale.
	instances atomic.Pointer[[]instance]

	// Departed pools still draining.
	closing sync.WaitGroup

	mu            sync.Mutex // guards pool publication and the fields below
	latestVersion uint64
	closed        bool
}

type poolManagerOption func(*poolManager)

func withPoolManagerLogger(l *slog.Logger) poolManagerOption {
	return func(pm *poolManager) {
		pm.logger = l.With(slog.String("component", "pool_manager"))
	}
}

func withPoolManagerFilters(filters ...filter.Filter) poolManagerOption {
	return func(pm *poolManager) {
		pm.filters = append(pm.filters, filters...)
	}
}

func withMetadataHandler(handler pgconn.NoticeHandler) poolManagerOption {
	return func(pm *poolManager) {
		configure := func(config *pgx.ConnConfig) {
			if config.RuntimeParams == nil {
				config.RuntimeParams = make(map[string]string)
			}

			// Ask Picodata to send query metadata in a NOTICE when it parses a query.
			config.RuntimeParams["pico_query_metadata"] = "true"

			// Ask Picodata to return SQLSTATE 42999 when a schema change invalidates
			// a prepared statement, so the driver can evict the query's metadata.
			config.RuntimeParams["pico_stmt_invalidation"] = "true"

			onNotice := config.OnNotice
			config.OnNotice = handler
			if onNotice != nil {
				config.OnNotice = func(conn *pgconn.PgConn, notice *pgconn.Notice) {
					handler(conn, notice)
					onNotice(conn, notice)
				}
			}
		}

		// The user's hook can change runtime parameters and OnNotice on the
		// per-connection config, so apply metadata configuration after it runs.
		if beforeConnect := pm.config.BeforeConnect; beforeConnect != nil {
			pm.config.BeforeConnect = func(ctx context.Context, config *pgx.ConnConfig) error {
				if err := beforeConnect(ctx, config); err != nil {
					return err
				}
				configure(config)
				return nil
			}
		} else {
			configure(pm.config.ConnConfig)
		}
	}
}

// newPoolManager opens no pools: the first reconcile does, the DSN's own host
// included and filtered like any other node.
func newPoolManager(config *pgxpool.Config, connPerInstance int32, opts ...poolManagerOption) *poolManager {
	pm := &poolManager{
		logger:                slog.New(slog.DiscardHandler),
		config:                config.Copy(),
		connectionPerInstance: connPerInstance,
	}

	pm.instances.Store(new([]instance))

	for _, opt := range opts {
		opt(pm)
	}

	return pm
}

func (pm *poolManager) PoolSize() int {
	return len(*pm.instances.Load())
}

func (pm *poolManager) getConfig() *pgxpool.Config {
	return pm.config.Copy()
}

// pick maps a strategy's selector onto one immutable rotation.
func (pm *poolManager) pick(selector uint64) *pgxpool.Pool {
	pools := *pm.instances.Load()

	size := len(pools)
	if size == 0 {
		return nil
	}

	index := selector
	index %= uint64(size)

	inst := pools[index]
	pm.logger.LogAttrs(context.Background(), slog.LevelDebug, "pool selected",
		slog.String("address", inst.addr),
		slog.String("routing", "balanced"),
	)

	return inst.pool
}

func (pm *poolManager) getByBucket(tier string, bucketID uint64) *pgxpool.Pool {
	for _, inst := range *pm.instances.Load() {
		for _, bucketRange := range inst.bucketRanges[tier] {
			if bucketID >= bucketRange.Start && bucketID <= bucketRange.End {
				pm.logger.LogAttrs(context.Background(), slog.LevelDebug, "pool selected",
					slog.String("address", inst.addr),
					slog.String("routing", "shard_aware"),
					slog.String("tier", tier),
					slog.Uint64("bucket_id", bucketID),
				)

				return inst.pool
			}
		}
	}

	return nil
}

// allowNode reports whether every configured filter accepts the node.
func allowNode(node tpm.NodeInfo, filters []filter.Filter) bool {
	for _, filter := range filters {
		if !filter.Allow(node) {
			return false
		}
	}

	return true
}

// reconcile brings the open pools in line with the snapshot and configured
// filters, and returns how many it left open.
func (pm *poolManager) reconcile(snapshot tpm.Snapshot) int {
	version := snapshot.Version()
	nodes := snapshot.Nodes()

	// Evaluate configured filters outside the lock, once per candidate node.
	nodesByID := make(map[string]tpm.NodeInfo, len(nodes))
	onlineCount := 0
	allowedOnline := false
	for _, node := range nodes {
		if node.State == tpm.StateOnline {
			onlineCount++
		}

		if !allowNode(node, pm.filters) {
			continue
		}

		nodesByID[node.ID] = node
		if node.State == tpm.StateOnline {
			allowedOnline = true
		}
	}

	pm.mu.Lock()
	defer pm.mu.Unlock()

	// close() is final: a late reconcile would reopen pools nobody closes.
	if pm.closed {
		return 0
	}

	current := *pm.instances.Load()

	if version < pm.latestVersion {
		pm.logger.Warn("stale topology snapshot ignored",
			slog.Uint64("version", version),
			slog.Uint64("latest", pm.latestVersion),
		)

		return len(current)
	}

	pm.latestVersion = version

	if onlineCount != 0 && !allowedOnline {
		pm.logger.Warn("every online node is hidden by filter",
			slog.Uint64("version", version),
			slog.Int("online", onlineCount),
		)
	}

	next := make([]instance, 0, len(current))
	kept := make(map[string]struct{}, len(current))

	// A node that changed address is not a survivor: its pool points at the old host.
	for _, inst := range current {
		node, ok := nodesByID[inst.uuid]
		if !ok || node.State != tpm.StateOnline || node.Address != inst.addr {
			continue
		}

		// Rebuild bucket ranges on every topology update
		inst.bucketRanges = nil

		next = append(next, inst)
		kept[inst.uuid] = struct{}{}
	}

	for _, node := range nodes {
		uuid := node.ID
		if _, allowed := nodesByID[uuid]; !allowed {
			continue
		}

		switch node.State {
		case tpm.StateOnline:
			// Opened below.
		case tpm.StateOffline:
			continue
		default:
			pm.logger.Warn("node with unknown state is ignored",
				slog.String("uuid", uuid),
				slog.String("state", node.State),
			)

			continue
		}

		if _, ok := kept[uuid]; ok {
			continue
		}

		inst, err := pm.createPool(uuid, node.Address)
		if err != nil {
			pm.logger.Error("failed to open a pool",
				slog.String("uuid", uuid),
				slog.String("address", node.Address),
				slog.Any("error", err),
			)

			continue
		}

		next = append(next, inst)

		pm.logger.Debug("a pool for instance was opened",
			slog.String("uuid", uuid),
			slog.String("address", node.Address),
		)
	}

	indexByUUID := make(map[string]int, len(next))
	for i := range next {
		inst := &next[i]
		// An empty master ID denotes an unknown master and must not
		// match an instance with an empty ID.
		if inst.uuid != "" {
			indexByUUID[inst.uuid] = i
		}
	}

	report := snapshot.Clone()
	for tier, ranges := range report.BucketRanges {
		for _, bucketRange := range ranges {
			replicaset, ok := report.Replicasets[bucketRange.ReplicasetID]
			if !ok {
				continue
			}

			index, ok := indexByUUID[replicaset.CurrentMasterID]
			if !ok {
				continue
			}

			inst := &next[index]
			if inst.bucketRanges == nil {
				inst.bucketRanges = make(map[string][]tpm.BucketRange)
			}
			inst.bucketRanges[tier] = append(inst.bucketRanges[tier], bucketRange)
		}
	}

	pm.instances.Store(&next)

	// Close blocks on checked-out connections; the topology listener cannot wait.
	for _, inst := range current {
		if _, ok := kept[inst.uuid]; ok {
			continue
		}

		pm.closing.Add(1) // under pm.mu, so close() cannot miss it

		go func() {
			defer pm.closing.Done()

			inst.pool.Close()
			pm.logger.Debug("pool closed",
				slog.String("uuid", inst.uuid),
				slog.String("address", inst.addr),
			)
		}()
	}

	pm.logger.Debug("topology reconciled",
		slog.Uint64("version", version),
		slog.Int("pools", len(next)),
	)

	return len(next)
}

// createPool does not publish the pool: only reconcile decides what the
// manager serves.
func (pm *poolManager) createPool(uuid string, address string) (instance, error) {
	host, portStr, err := net.SplitHostPort(address)
	if err != nil {
		return instance{}, fmt.Errorf("invalid address format: %q", address)
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		return instance{}, fmt.Errorf("parse port error [port: %s]: %w", portStr, err)
	}

	if port < 1 || port > 65535 {
		return instance{}, fmt.Errorf("port out of range [port: %d]", port)
	}

	connCfg := pm.config.Copy()
	connCfg.ConnConfig.Host = host
	connCfg.ConnConfig.Port = uint16(port)

	if pm.connectionPerInstance != 0 {
		connCfg.MaxConns = int32(pm.connectionPerInstance)
	}

	pool, err := pgxpool.NewWithConfig(context.Background(), connCfg)
	if err != nil {
		return instance{}, fmt.Errorf("failed to create pgxpool: %w", err)
	}

	return instance{uuid: uuid, addr: address, pool: pool}, nil
}

// close closes every pool the manager owns and blocks until they are done,
// including the ones reconcile is still closing in the background.
func (pm *poolManager) close() {
	pm.mu.Lock()

	pm.closed = true

	// Empty the rotation first: a racing lookup then finds nothing rather than a
	// pool already going away, and no further Add can reach pm.closing.
	current := *pm.instances.Load()
	pm.instances.Store(new([]instance))

	pm.mu.Unlock()

	// Unlocked: the callers returning those connections go through pick. Closed
	// together: each Close waits for its own pool, so serial would cost the sum.
	for _, inst := range current {
		pm.closing.Add(1)

		go func() {
			defer pm.closing.Done()

			inst.pool.Close()
		}()
	}

	pm.closing.Wait()
}

// ping fails on an empty manager: a client with no pools is not healthy.
func (pm *poolManager) ping(ctx context.Context) error {
	instances := *pm.instances.Load()
	if len(instances) == 0 {
		return ErrNoConnections
	}

	for _, inst := range instances {
		if err := pingPool(ctx, inst.pool); err != nil {
			return err
		}
	}

	return nil
}

func (pm *poolManager) reset() {
	for _, inst := range *pm.instances.Load() {
		inst.pool.Reset()
	}
}

func pingPool(ctx context.Context, p *pgxpool.Pool) error {
	c, err := p.Acquire(ctx)
	if err != nil {
		return err
	}
	defer c.Release()

	if _, err = c.Exec(ctx, "SELECT 1"); err != nil {
		return fmt.Errorf("ping pool error: %w", err)
	}

	return nil
}
