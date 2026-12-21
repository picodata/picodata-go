package dynamic

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"git.picodata.io/core/drivers/picodata-go/v2/topology"
	"github.com/jackc/pgx/v5"
)

// defaultQueryTimeout specifies the maximum time allowed for a single node topology query.
const defaultQueryTimeout = 3 * time.Second

// Source discovers and fetches cluster topology by querying nodes dynamically.
type Source struct {
	logger         *slog.Logger
	baseConfig     *pgx.ConnConfig
	bootstrapAddrs []string
	// discoveredAddrs caches the addresses of online nodes found during the last successful fetch.
	discoveredAddrs atomic.Pointer[[]string]

	// Counted, not clock-based: consumers drop reports older than the last one
	// applied, and a clock stepping backwards would freeze them.
	version atomic.Uint64
}

// Option applies a configuration option to the Dynamic Source.
type Option func(*Source)

// WithLogger takes the root logger and wraps it with the dynamic package tag.
func WithLogger(l *slog.Logger) Option {
	return func(s *Source) {
		s.logger = l.With(slog.String("component", "topology.source.dynamic"))
	}
}

// New creates a new DynamicSource with a base connection configuration and initial bootstrap addresses.
func New(baseConfig *pgx.ConnConfig, bootstrapAddrs []string, opts ...Option) *Source {
	s := &Source{
		logger:         slog.New(slog.DiscardHandler),
		baseConfig:     baseConfig.Copy(),
		bootstrapAddrs: bootstrapAddrs,
	}

	for _, opt := range opts {
		opt(s)
	}

	s.discoveredAddrs.Store(&[]string{})
	return s
}

// Fetch queries the cluster nodes sequentially until it successfully retrieves the current topology.
// Replicasets without instances with pgproto addresses are not reported.
func (p *Source) Fetch(ctx context.Context) (*topology.ClusterTopology, error) {
	var addrs []string
	if discoveredAddrs := p.discoveredAddrs.Load(); discoveredAddrs != nil {
		addrs = append(addrs, *discoveredAddrs...)
	}
	addrs = append(addrs, p.bootstrapAddrs...)

	if len(addrs) == 0 {
		return nil, errors.New("dynamic source: no hosts available")
	}

	var snapshot *topology.ClusterTopology
	var errs []error

	for _, addr := range addrs {
		nodeCtx, cancel := context.WithTimeout(ctx, defaultQueryTimeout)
		res, err := p.queryTopology(nodeCtx, addr)
		cancel()
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("dynamic source: %w", err)
		}

		if err != nil {
			errs = append(errs, fmt.Errorf("host %s: %w", addr, err))
			continue
		}
		if len(res.Nodes) == 0 {
			errs = append(errs, fmt.Errorf("host %s: empty topology", addr))
			continue
		}

		snapshot = res
		break
	}

	if snapshot == nil {
		return nil, fmt.Errorf("dynamic source: discovery failed: %w", errors.Join(errs...))
	}

	newAddrs := make([]string, 0, len(snapshot.Nodes))
	for _, node := range snapshot.Nodes {
		if node.State == topology.StateOnline && node.Address != "" {
			newAddrs = append(newAddrs, node.Address)
		}
	}
	p.discoveredAddrs.Store(&newAddrs)

	snapshot.Version = p.version.Add(1)
	return snapshot, nil
}

func (p *Source) queryTopology(ctx context.Context, addr string) (*topology.ClusterTopology, error) {
	const connsStateQuery = `
		SELECT pi.uuid,
		       ppa.address,
		       pi.current_state,
		       pi.tier,
		       pr.uuid,
		       pr.tier,
		       master.uuid
		FROM   _pico_peer_address AS ppa
		       JOIN _pico_instance AS pi
		         ON ppa.raft_id = pi.raft_id
		       LEFT JOIN _pico_replicaset AS pr
		         ON pi.replicaset_name = pr.name
		       LEFT JOIN _pico_instance AS master
		         ON pr.current_master_name = master.name
		WHERE  ppa.connection_type = 'pgproto';
	`

	nodeCfg := p.baseConfig.Copy()

	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		nodeCfg.Host = addr
	} else {
		nodeCfg.Host = host
		var portNum uint16
		if _, fmtErr := fmt.Sscanf(portStr, "%d", &portNum); fmtErr == nil {
			nodeCfg.Port = portNum
		}
	}

	conn, err := pgx.ConnectConfig(ctx, nodeCfg)
	if err != nil {
		return nil, fmt.Errorf("dynamic source: connection error: %w", err)
	}

	defer func() {
		if err := conn.Close(ctx); err != nil {
			p.logger.Warn("failed to close connection properly", slog.Any("error", err))
		}
	}()

	rows, err := conn.Query(ctx, connsStateQuery)
	if err != nil {
		return nil, fmt.Errorf("dynamic source: query error: %w", err)
	}
	defer rows.Close()

	snapshot := &topology.ClusterTopology{
		Nodes:       make(map[string]topology.NodeInfo),
		Replicasets: make(map[string]topology.ReplicasetInfo),
	}

	for rows.Next() {
		node, replicaset, err := scanTopologyRow(rows)
		if err != nil {
			return nil, err
		}

		snapshot.Nodes[node.ID] = node
		if replicaset != nil {
			snapshot.Replicasets[replicaset.ID] = *replicaset
		}
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dynamic source: rows processing error: %w", err)
	}
	rows.Close()

	snapshot.BucketCounts, err = queryTiers(ctx, conn)
	if err != nil {
		return nil, err
	}

	for tier, count := range snapshot.BucketCounts {
		if count == 0 {
			if snapshot.BucketRanges == nil {
				snapshot.BucketRanges = make(map[string][]topology.BucketRange)
			}
			snapshot.BucketRanges[tier] = []topology.BucketRange{}
			continue
		}

		if ctx.Err() != nil {
			continue
		}

		var rawJSON []byte
		err := conn.QueryRow(ctx, "SELECT _pico_bucket($1)", tier).Scan(&rawJSON)
		var ranges []topology.BucketRange
		if err == nil {
			ranges, err = decodeBucketRanges(rawJSON, tier)
		}
		if err != nil {
			p.logger.Warn("failed to fetch bucket ranges",
				slog.String("tier", tier),
				slog.Any("error", err),
			)
			continue
		}

		if snapshot.BucketRanges == nil {
			snapshot.BucketRanges = make(map[string][]topology.BucketRange)
		}
		snapshot.BucketRanges[tier] = ranges
	}

	return snapshot, nil
}

func queryTiers(ctx context.Context, conn *pgx.Conn) (map[string]uint64, error) {
	rows, err := conn.Query(ctx, "SELECT name, bucket_count FROM _pico_tier")
	if err != nil {
		return nil, fmt.Errorf("dynamic source: query tiers: %w", err)
	}
	defer rows.Close()

	tiers := make(map[string]uint64)
	for rows.Next() {
		var name string
		var count uint64
		if err := rows.Scan(&name, &count); err != nil {
			return nil, fmt.Errorf("dynamic source: scan tier: %w", err)
		}
		tiers[name] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("dynamic source: tier rows processing error: %w", err)
	}
	return tiers, nil
}

func scanTopologyRow(rows pgx.Row) (topology.NodeInfo, *topology.ReplicasetInfo, error) {
	var (
		node            topology.NodeInfo
		replicaset      *topology.ReplicasetInfo
		rawJSON         []byte
		replicasetID    *string
		replicasetTier  *string
		currentMasterID *string
	)

	if err := rows.Scan(&node.ID, &node.Address, &rawJSON, &node.Tier,
		&replicasetID, &replicasetTier, &currentMasterID); err != nil {
		return topology.NodeInfo{}, nil, fmt.Errorf("dynamic source: scan error: %w", err)
	}

	state, err := decodeState(rawJSON)
	if err != nil {
		return topology.NodeInfo{}, nil, err
	}
	node.State = state

	if replicasetID != nil {
		node.ReplicasetID = *replicasetID
		replicaset = &topology.ReplicasetInfo{ID: *replicasetID}
		if replicasetTier != nil {
			replicaset.Tier = *replicasetTier
		}
		if currentMasterID != nil {
			replicaset.CurrentMasterID = *currentMasterID
		}
	}

	return node, replicaset, nil
}

func decodeState(rawJSON []byte) (string, error) {
	var values []json.RawMessage
	if err := json.Unmarshal(rawJSON, &values); err != nil {
		return "", fmt.Errorf("state payload must be a json array: %w", err)
	}
	if len(values) == 0 {
		return "", errors.New("state array is empty")
	}

	var state string
	if err := json.Unmarshal(values[0], &state); err != nil {
		return "", fmt.Errorf("state must be a string: %w", err)
	}
	return state, nil
}

// decodeBucketRanges preserves incomplete and overlapping ranges; only their
// structure and tier are checked here. An empty array is valid, unlike null.
func decodeBucketRanges(rawJSON []byte, tier string) ([]topology.BucketRange, error) {
	var values []struct {
		TierName              string  `json:"tier_name"`
		BucketIDStart         *uint64 `json:"bucket_id_start"`
		BucketIDEnd           *uint64 `json:"bucket_id_end"`
		CurrentReplicasetUUID string  `json:"current_replicaset_uuid"`
	}
	if err := json.Unmarshal(rawJSON, &values); err != nil {
		return nil, fmt.Errorf("bucket ranges for tier %q must be a json array of range objects: %w", tier, err)
	}
	if values == nil {
		return nil, fmt.Errorf("bucket ranges for tier %q must be a json array, not null", tier)
	}

	ranges := make([]topology.BucketRange, 0, len(values))
	for i, value := range values {
		if value.TierName == "" || value.TierName != tier {
			return nil, fmt.Errorf("bucket ranges for tier %q: range %d has tier_name %q", tier, i, value.TierName)
		}
		if value.CurrentReplicasetUUID == "" {
			return nil, fmt.Errorf("bucket ranges for tier %q: range %d requires current_replicaset_uuid", tier, i)
		}
		if value.BucketIDStart == nil || value.BucketIDEnd == nil {
			return nil, fmt.Errorf("bucket ranges for tier %q: range %d requires bucket_id_start and bucket_id_end", tier, i)
		}
		start, end := *value.BucketIDStart, *value.BucketIDEnd
		if start == 0 || end < start {
			return nil, fmt.Errorf("bucket ranges for tier %q: range %d has invalid bucket bounds [%d, %d]", tier, i, start, end)
		}
		ranges = append(ranges, topology.BucketRange{Start: start, End: end, ReplicasetID: value.CurrentReplicasetUUID})
	}
	slices.SortStableFunc(ranges, func(a, b topology.BucketRange) int {
		return cmp.Compare(a.Start, b.Start)
	})
	return ranges, nil
}
