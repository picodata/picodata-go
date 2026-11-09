package dynamic_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"git.picodata.io/core/drivers/picodata-go/internal/testenv"
	"git.picodata.io/core/drivers/picodata-go/topology"
	"git.picodata.io/core/drivers/picodata-go/topology/source/dynamic"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Consumers drop reports older than the last applied, so the version has to grow
// on its own rather than follow a clock.
func TestFetchVersionIsMonotonic(t *testing.T) {
	testenv.RequireCluster(t)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	testenv.WaitReady(t, ctx, 1, 1)

	cfg, err := pgx.ParseConfig(testenv.URI())
	require.NoError(t, err)

	source := dynamic.New(cfg, []string{net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port))})

	first, err := source.Fetch(ctx)
	require.NoError(t, err)

	second, err := source.Fetch(ctx)
	require.NoError(t, err)

	assert.Greater(t, second.Version, first.Version)
	assert.Equal(t, first.Version+1, second.Version, "the version counts fetches")
}

type queryCounter struct {
	beforeQuery func(context.Context, pgx.TraceQueryStartData) context.Context
}

func (c *queryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if c.beforeQuery != nil {
		return c.beforeQuery(ctx, data)
	}
	return ctx
}

func (*queryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestFetchTopology(t *testing.T) {
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	testenv.WaitReady(t, ctx, 2, 2)

	cfg, err := pgx.ParseConfig(testenv.URI())
	require.NoError(t, err)
	source := dynamic.New(cfg, []string{net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port))})
	got, err := source.Fetch(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, got.Nodes)
	require.GreaterOrEqual(t, len(got.Replicasets), 2)
	assert.Equal(t, map[string]uint64{"default": 3000, "arbiter": 3000}, got.BucketCounts)
	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	for tier := range got.BucketCounts {
		var rawJSON []byte
		require.NoError(t, conn.QueryRow(ctx, "SELECT _pico_bucket($1)", tier).Scan(&rawJSON))
		var direct []struct {
			Tier         string `json:"tier_name"`
			Start        uint64 `json:"bucket_id_start"`
			End          uint64 `json:"bucket_id_end"`
			ReplicasetID string `json:"current_replicaset_uuid"`
		}
		require.NoError(t, json.Unmarshal(rawJSON, &direct))
		expected := make([]topology.BucketRange, 0, len(direct))
		for _, entry := range direct {
			assert.Equal(t, tier, entry.Tier)
			expected = append(expected, topology.BucketRange{Start: entry.Start, End: entry.End, ReplicasetID: entry.ReplicasetID})
		}
		require.Contains(t, got.BucketRanges, tier)
		ranges := got.BucketRanges[tier]
		require.NotNil(t, ranges)
		assert.ElementsMatch(t, expected, ranges)
		for i, bucketRange := range ranges {
			require.Contains(t, got.Replicasets, bucketRange.ReplicasetID)
			assert.Equal(t, tier, got.Replicasets[bucketRange.ReplicasetID].Tier)
			assert.Greater(t, bucketRange.Start, uint64(0))
			assert.GreaterOrEqual(t, bucketRange.End, bucketRange.Start)
			assert.LessOrEqual(t, bucketRange.End, got.BucketCounts[tier])
			if i > 0 {
				assert.GreaterOrEqual(t, bucketRange.Start, ranges[i-1].Start)
			}
		}
	}
	for id, node := range got.Nodes {
		assert.Equal(t, id, node.ID)
		require.Contains(t, got.Replicasets, node.ReplicasetID)
		assert.Equal(t, node.Tier, got.Replicasets[node.ReplicasetID].Tier)
		require.Contains(t, got.BucketCounts, node.Tier)
	}
	for id, replicaset := range got.Replicasets {
		assert.Equal(t, id, replicaset.ID)
		require.NotEmpty(t, replicaset.CurrentMasterID)
		assert.Contains(t, got.Nodes, replicaset.CurrentMasterID)
		assert.Contains(t, got.BucketCounts, replicaset.Tier)
	}
}

func TestFetchFailureDoesNotAdvanceVersion(t *testing.T) {
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	testenv.WaitReady(t, ctx, 1, 1)

	cfg, err := pgx.ParseConfig(testenv.URI())
	require.NoError(t, err)
	source := dynamic.New(cfg, []string{net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port))})
	first, err := source.Fetch(ctx)
	require.NoError(t, err)

	failedCtx, stop := context.WithCancel(ctx)
	stop()
	failed, err := source.Fetch(failedCtx)
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, failed)

	next, err := source.Fetch(ctx)
	require.NoError(t, err)
	assert.Equal(t, first.Version+1, next.Version)
}

func TestFetchTriesNextHost(t *testing.T) {
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	testenv.WaitReady(t, ctx, 1, 1)

	cfg, err := pgx.ParseConfig(testenv.URI())
	require.NoError(t, err)
	source := dynamic.New(cfg, []string{"127.0.0.1:1", net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port))})
	got, err := source.Fetch(ctx)
	require.NoError(t, err)
	assert.NotEmpty(t, got.Nodes)
	assert.NotEmpty(t, got.Replicasets)
	assert.NotEmpty(t, got.BucketCounts)
}

func TestFetchBucketRangeFailures(t *testing.T) {
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	testenv.WaitReady(t, ctx, 2, 2)

	cfg, err := pgx.ParseConfig(testenv.URI())
	require.NoError(t, err)
	var failTier string
	var failAll bool
	replacement := "__gl48_missing_tier__"
	cfg.Tracer = &queryCounter{beforeQuery: func(ctx context.Context, data pgx.TraceQueryStartData) context.Context {
		if data.SQL == "SELECT _pico_bucket($1)" && (failAll || data.Args[0] == failTier) {
			// Exercise a real server error or a response for the wrong tier.
			data.Args[0] = replacement
		}
		return ctx
	}}
	var warnings bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&warnings, nil))
	source := dynamic.New(cfg, []string{net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port))}, dynamic.WithLogger(logger))
	first, err := source.Fetch(ctx)
	require.NoError(t, err)
	require.Contains(t, first.BucketRanges, "default")
	require.Contains(t, first.BucketRanges, "arbiter")

	failTier = "default"
	for _, target := range []string{"__gl48_missing_tier__", "arbiter"} {
		replacement = target
		warnings.Reset()
		partial, err := source.Fetch(ctx)
		require.NoError(t, err)
		assert.NotEmpty(t, partial.Nodes)
		assert.NotEmpty(t, partial.Replicasets)
		assert.Equal(t, first.BucketCounts, partial.BucketCounts)
		assert.NotContains(t, partial.BucketRanges, "default")
		assert.Contains(t, partial.BucketRanges, "arbiter")
		assert.Contains(t, warnings.String(), `"level":"WARN"`)
		assert.Contains(t, warnings.String(), `"tier":"default"`)
		assert.Contains(t, warnings.String(), `"error":`)
	}

	failAll = true
	replacement = "__gl48_missing_tier__"
	unavailable, err := source.Fetch(ctx)
	require.NoError(t, err)
	assert.NotEmpty(t, unavailable.Nodes)
	assert.Nil(t, unavailable.BucketRanges)
	assert.Contains(t, first.BucketRanges, "default", "a new fetch must not mutate an earlier report")

	failAll, failTier = false, ""
	restored, err := source.Fetch(ctx)
	require.NoError(t, err)
	assert.Contains(t, restored.BucketRanges, "default")
	assert.Contains(t, restored.BucketRanges, "arbiter")
}

func TestFetchCancellationDuringDiscovery(t *testing.T) {
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	testenv.WaitReady(t, ctx, 2, 2)

	for _, query := range []string{"SELECT name, bucket_count FROM _pico_tier", "SELECT _pico_bucket($1)"} {
		t.Run(query, func(t *testing.T) {
			cfg, err := pgx.ParseConfig(testenv.URI())
			require.NoError(t, err)
			fetchCtx, stop := context.WithCancel(ctx)
			defer stop()
			counter := &queryCounter{beforeQuery: func(ctx context.Context, data pgx.TraceQueryStartData) context.Context {
				if data.SQL == query {
					stop()
				}
				return ctx
			}}
			cfg.Tracer = counter
			source := dynamic.New(cfg, []string{net.JoinHostPort(cfg.Host, fmt.Sprintf("%d", cfg.Port))})
			failed, err := source.Fetch(fetchCtx)
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, failed)

			counter.beforeQuery = nil
			next, err := source.Fetch(ctx)
			require.NoError(t, err)
			assert.Equal(t, uint64(1), next.Version)
		})
	}
}

func TestFetchTiersWithoutPgprotoInstances(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	source, server := newDiscoveryStub(t, nil)

	got, err := source.Fetch(ctx)
	server.wait.Wait()
	require.NoError(t, err)
	assert.Len(t, got.Nodes, 1)
	assert.Len(t, got.Replicasets, 1)
	assert.Equal(t, map[string]uint64{"default": 3000, "empty": 0, "hidden": 100}, got.BucketCounts)
	assert.Equal(t, map[string][]topology.BucketRange{
		"default": {{Start: 1, End: 3000, ReplicasetID: "rs-1"}},
		"empty":   {},
		"hidden":  {{Start: 1, End: 100, ReplicasetID: "rs-hidden"}},
	}, got.BucketRanges)
	assert.ElementsMatch(t, []string{"default", "hidden"}, server.bucketQueries,
		"zero-bucket tiers must not call _pico_bucket")
}

func TestFetchTierQueryFailureDoesNotPublishOrAdvanceVersion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	source, server := newDiscoveryStub(t, nil)
	first, err := source.Fetch(ctx)
	server.wait.Wait()
	require.NoError(t, err)
	require.Equal(t, uint64(1), first.Version)
	expected := first.Clone()

	server.failTiers = true
	server.bucketQueries = nil
	failed, err := source.Fetch(ctx)
	server.wait.Wait()
	require.ErrorContains(t, err, "query tiers")
	assert.Nil(t, failed, "core rows alone must not become a successful discovery")
	assert.Empty(t, server.bucketQueries)
	assert.Equal(t, expected, first, "a failed fetch must not mutate an earlier report")

	server.failTiers = false
	restored, err := source.Fetch(ctx)
	server.wait.Wait()
	require.NoError(t, err)
	assert.Equal(t, first.Version+1, restored.Version)
	expected.Version = restored.Version
	assert.Equal(t, expected, restored)
}

func TestFetchBucketTimeoutPreservesCoreAndZeroBucketTiers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var bucketContext context.Context
	tracer := &queryCounter{beforeQuery: func(ctx context.Context, data pgx.TraceQueryStartData) context.Context {
		if data.SQL == "SELECT _pico_bucket($1)" {
			bucketContext = ctx
		}
		return ctx
	}}
	source, server := newDiscoveryStub(t, tracer)
	server.stallBuckets = true

	got, err := source.Fetch(ctx)
	server.wait.Wait()
	require.NoError(t, err)
	require.NoError(t, ctx.Err(), "the caller's context must remain active")
	require.NotNil(t, bucketContext)
	assert.ErrorIs(t, bucketContext.Err(), context.DeadlineExceeded)
	assert.Equal(t, uint64(1), got.Version)
	assert.Equal(t, map[string]topology.NodeInfo{
		"node-1": {ID: "node-1", Address: "127.0.0.1:5432", State: topology.StateOnline, Tier: "default", ReplicasetID: "rs-1"},
	}, got.Nodes)
	assert.Equal(t, map[string]topology.ReplicasetInfo{
		"rs-1": {ID: "rs-1", Tier: "default", CurrentMasterID: "node-1"},
	}, got.Replicasets)
	assert.Equal(t, map[string]uint64{"default": 3000, "empty": 0, "hidden": 100}, got.BucketCounts)
	assert.Equal(t, map[string][]topology.BucketRange{"empty": {}}, got.BucketRanges)
}

// discoveryStub uses pgproto over an in-memory connection so discovery failures
// can be tested without changing a cluster. Only the default tier has a node.
type discoveryStub struct {
	failTiers     bool
	stallBuckets  bool
	bucketQueries []string
	wait          sync.WaitGroup
}

func newDiscoveryStub(t *testing.T, tracer pgx.QueryTracer) (*dynamic.Source, *discoveryStub) {
	t.Helper()
	server := &discoveryStub{}
	cfg, err := pgx.ParseConfig("host=127.0.0.1 user=test sslmode=disable")
	require.NoError(t, err)
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	cfg.Tracer = tracer
	cfg.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, peer := net.Pipe()
		server.wait.Add(1)
		go func() {
			defer server.wait.Done()
			err := server.serve(peer)
			assert.NoError(t, peer.Close())
			assert.NoError(t, err)
		}()
		return client, nil
	}
	return dynamic.New(cfg, []string{"127.0.0.1:5432"}), server
}

func (s *discoveryStub) serve(conn net.Conn) error {
	backend := pgproto3.NewBackend(conn, conn)
	startup, err := backend.ReceiveStartupMessage()
	if err != nil {
		return err
	}
	if _, ok := startup.(*pgproto3.CancelRequest); ok {
		return nil
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := backend.Flush(); err != nil {
		return err
	}
	for {
		message, err := backend.Receive()
		if err != nil {
			return err
		}
		if _, ok := message.(*pgproto3.Terminate); ok {
			return nil
		}
		query, ok := message.(*pgproto3.Query)
		if !ok {
			return fmt.Errorf("unexpected message %T", message)
		}
		var rows [][]string
		var oids []uint32
		switch {
		case strings.Contains(query.String, "_pico_peer_address"):
			rows = [][]string{{"node-1", "127.0.0.1:5432", `["Online", 1]`, "default", "rs-1", "default", "node-1"}}
			oids = []uint32{pgtype.TextOID, pgtype.TextOID, pgtype.JSONBOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID, pgtype.TextOID}
		case query.String == "SELECT name, bucket_count FROM _pico_tier":
			if s.failTiers {
				backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "42501", Message: "tier query denied"})
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := backend.Flush(); err != nil {
					return err
				}
				continue
			}
			rows = [][]string{{"default", "3000"}, {"empty", "0"}, {"hidden", "100"}}
			oids = []uint32{pgtype.TextOID, pgtype.Int8OID}
		case strings.HasPrefix(query.String, "SELECT _pico_bucket("):
			var tier, owner string
			var count int
			switch {
			case strings.Contains(query.String, "'default'"):
				tier, owner, count = "default", "rs-1", 3000
			case strings.Contains(query.String, "'hidden'"):
				tier, owner, count = "hidden", "rs-hidden", 100
			default:
				return fmt.Errorf("unexpected bucket query: %s", query.String)
			}
			s.bucketQueries = append(s.bucketQueries, tier)
			if s.stallBuckets {
				message, err := backend.Receive()
				_, terminated := message.(*pgproto3.Terminate)
				if !terminated && err != io.EOF && err != io.ErrUnexpectedEOF {
					return fmt.Errorf("expected connection close after timeout, got %v", err)
				}
				return nil
			}
			rows = [][]string{{fmt.Sprintf(`[{"tier_name":%q,"bucket_id_start":1,"bucket_id_end":%d,"current_replicaset_uuid":%q}]`, tier, count, owner)}}
			oids = []uint32{pgtype.JSONBOID}
		default:
			return fmt.Errorf("unexpected query: %s", query.String)
		}
		fields := make([]pgproto3.FieldDescription, len(oids))
		for i, oid := range oids {
			fields[i] = pgproto3.FieldDescription{Name: fmt.Append(nil, i), DataTypeOID: oid, DataTypeSize: -1, TypeModifier: -1}
		}
		backend.Send(&pgproto3.RowDescription{Fields: fields})
		for _, row := range rows {
			values := make([][]byte, len(row))
			for i, value := range row {
				values[i] = []byte(value)
			}
			backend.Send(&pgproto3.DataRow{Values: values})
		}
		backend.Send(&pgproto3.CommandComplete{CommandTag: fmt.Appendf(nil, "SELECT %d", len(rows))})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if err := backend.Flush(); err != nil {
			return err
		}
	}
}
