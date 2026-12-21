package dynamic

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"git.picodata.io/core/drivers/picodata-go/v2/topology"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type topologyRowScanner struct {
	values []any
}

func (r *topologyRowScanner) Scan(dest ...any) error {
	oids := []uint32{
		pgtype.TextOID, pgtype.TextOID, pgtype.JSONBOID, pgtype.TextOID,
		pgtype.TextOID, pgtype.TextOID, pgtype.TextOID,
	}
	fields := make([]pgconn.FieldDescription, len(oids))
	values := make([][]byte, len(oids))
	for i, oid := range oids {
		fields[i].DataTypeOID = oid
		if value := r.values[i]; value != nil {
			values[i] = fmt.Appendf(nil, "%v", value)
		}
	}
	return pgx.ScanRow(pgtype.NewMap(), fields, values, dest...)
}

func topologyRowValues(id, replicaset, tier, master string) []any {
	return []any{id, id + ":5432", `["Online", 1]`, tier, replicaset, tier, master}
}

func TestScanTopologyRow(t *testing.T) {
	node, replicaset, err := scanTopologyRow(&topologyRowScanner{values: topologyRowValues("node-1", "rs-1", "default", "node-1")})
	require.NoError(t, err)
	assert.Equal(t, topology.NodeInfo{
		ID: "node-1", Address: "node-1:5432", ReplicasetID: "rs-1", Tier: "default", State: topology.StateOnline,
	}, node)
	assert.Equal(t, &topology.ReplicasetInfo{
		ID: "rs-1", Tier: "default", CurrentMasterID: "node-1",
	}, replicaset)
}

func TestScanTopologyRowNullableMetadata(t *testing.T) {
	for _, tt := range []struct {
		name       string
		nulls      []int
		replicaset bool
		master     string
	}{
		{"UnknownMaster", []int{6}, true, ""},
		{"MissingReplicaset", []int{4, 5, 6}, false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row := topologyRowValues("node-1", "rs-1", "default", "node-1")
			for _, i := range tt.nulls {
				row[i] = nil
			}
			node, replicaset, err := scanTopologyRow(&topologyRowScanner{values: row})
			require.NoError(t, err)
			assert.Equal(t, "default", node.Tier)
			assert.Equal(t, topology.StateOnline, node.State)
			if tt.replicaset {
				assert.Equal(t, "rs-1", node.ReplicasetID)
				assert.Equal(t, &topology.ReplicasetInfo{
					ID: "rs-1", Tier: "default", CurrentMasterID: tt.master,
				}, replicaset)
			} else {
				assert.Empty(t, node.ReplicasetID)
				assert.Nil(t, replicaset)
			}
		})
	}
}

func TestScanTopologyRowKeepsInstanceTier(t *testing.T) {
	row := topologyRowValues("node-1", "rs-1", "default", "node-1")
	row[5] = "other"
	node, replicaset, err := scanTopologyRow(&topologyRowScanner{values: row})
	require.NoError(t, err)
	assert.Equal(t, "default", node.Tier)
	assert.Equal(t, "other", replicaset.Tier)
}

func TestScanTopologyRowErrors(t *testing.T) {
	for _, tt := range []struct {
		name   string
		column int
		value  any
	}{
		{"ScanError", 0, nil},
		{"StateError", 2, "not json"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bad := topologyRowValues("node-2", "rs-1", "default", "node-1")
			bad[tt.column] = tt.value
			node, replicaset, err := scanTopologyRow(&topologyRowScanner{values: bad})
			require.Error(t, err)
			assert.Equal(t, topology.NodeInfo{}, node)
			assert.Nil(t, replicaset)
		})
	}
}

func TestDecodeState(t *testing.T) {
	for _, state := range []string{topology.StateOnline, topology.StateOffline} {
		got, err := decodeState(fmt.Appendf(nil, `[%q, 1]`, state))
		require.NoError(t, err)
		assert.Equal(t, state, got)
	}
	for _, payload := range []string{`not json`, `{}`, `[]`, `[1]`} {
		_, err := decodeState([]byte(payload))
		assert.Error(t, err, payload)
	}
}

func TestDecodeBucketRanges(t *testing.T) {
	const (
		firstID  = "ad033267-39ac-4ee4-822f-785d021db1cc"
		secondID = "d9c7e155-9434-4760-8a69-e62c42f22e4c"
		first    = `{"tier_name":"default","bucket_id_start":1,"bucket_id_end":8192,"current_replicaset_uuid":"` + firstID + `","target_replicaset_uuid":"` + secondID + `","state":"active"}`
		second   = `{"tier_name":"default","bucket_id_start":8193,"bucket_id_end":16384,"current_replicaset_uuid":"` + secondID + `","target_replicaset_uuid":"` + secondID + `","state":"active"}`
	)
	for _, tt := range []struct {
		name    string
		payload string
		want    []topology.BucketRange
	}{
		{"SingleRange", `[` + first + `]`, []topology.BucketRange{{Start: 1, End: 8192, ReplicasetID: firstID}}},
		{"UnsortedRanges", `[` + second + `,` + first + `]`, []topology.BucketRange{
			{Start: 1, End: 8192, ReplicasetID: firstID},
			{Start: 8193, End: 16384, ReplicasetID: secondID},
		}},
		{"EmptyArray", `[]`, []topology.BucketRange{}},
		{"UnknownOwnerAndMigrationState", `[{"tier_name":"default","bucket_id_start":5,"bucket_id_end":8,"current_replicaset_uuid":"unknown-owner","target_replicaset_uuid":"unknown-target","state":"future-state","extra":{"value":true}}]`, []topology.BucketRange{
			{Start: 5, End: 8, ReplicasetID: "unknown-owner"},
		}},
		{"UnusedFieldsIgnored", `[{"tier_name":"default","bucket_id_start":1,"bucket_id_end":8192,"current_replicaset_uuid":"` + firstID + `","target_replicaset_uuid":false,"state":[]}]`, []topology.BucketRange{
			{Start: 1, End: 8192, ReplicasetID: firstID},
		}},
		{"IncompleteCoverage", `[{"tier_name":"default","bucket_id_start":10,"bucket_id_end":10,"current_replicaset_uuid":"` + firstID + `"},{"tier_name":"default","bucket_id_start":20,"bucket_id_end":25,"current_replicaset_uuid":"` + firstID + `"}]`, []topology.BucketRange{
			{Start: 10, End: 10, ReplicasetID: firstID},
			{Start: 20, End: 25, ReplicasetID: firstID},
		}},
		{"OverlapsAndDuplicatesPreserved", `[` + first + `,` + strings.Replace(first, `8192`, `9000`, 1) + `,` + first + `,` + second + `]`, []topology.BucketRange{
			{Start: 1, End: 8192, ReplicasetID: firstID},
			{Start: 1, End: 9000, ReplicasetID: firstID},
			{Start: 1, End: 8192, ReplicasetID: firstID},
			{Start: 8193, End: 16384, ReplicasetID: secondID},
		}},
		{"Uint64Bounds", `[{"tier_name":"default","bucket_id_start":18446744073709551615,"bucket_id_end":18446744073709551615,"current_replicaset_uuid":"` + firstID + `"}]`, []topology.BucketRange{
			{Start: math.MaxUint64, End: math.MaxUint64, ReplicasetID: firstID},
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeBucketRanges([]byte(tt.payload), "default")
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDecodeBucketRangesErrors(t *testing.T) {
	const valid = `[{"tier_name":"default","bucket_id_start":1,"bucket_id_end":10,"current_replicaset_uuid":"rs-1","target_replicaset_uuid":"rs-2","state":"active"}]`
	for _, tt := range []struct {
		name    string
		payload string
	}{
		{"Unavailable", ``},
		{"MalformedJSON", `[{`},
		{"TrailingJSON", valid + `[]`},
		{"Null", `null`},
		{"Object", `{}`},
		{"String", `"ranges"`},
		{"NullRange", `[null]`},
		{"InvalidRangeType", `[1]`},
		{"InvalidTierType", strings.Replace(valid, `"default"`, `1`, 1)},
		{"InvalidOwnerType", strings.Replace(valid, `"rs-1"`, `{}`, 1)},
		{"InvalidStartType", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":"1"`, 1)},
		{"InvalidEndType", strings.Replace(valid, `"bucket_id_end":10`, `"bucket_id_end":true`, 1)},
		{"MissingTier", strings.Replace(valid, `"tier_name":"default",`, ``, 1)},
		{"MissingOwner", strings.Replace(valid, `"current_replicaset_uuid":"rs-1",`, ``, 1)},
		{"MissingStart", strings.Replace(valid, `"bucket_id_start":1,`, ``, 1)},
		{"MissingEnd", strings.Replace(valid, `"bucket_id_end":10,`, ``, 1)},
		{"NullTier", strings.Replace(valid, `"default"`, `null`, 1)},
		{"NullOwner", strings.Replace(valid, `"rs-1"`, `null`, 1)},
		{"NullStart", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":null`, 1)},
		{"NullEnd", strings.Replace(valid, `"bucket_id_end":10`, `"bucket_id_end":null`, 1)},
		{"EmptyOwner", strings.Replace(valid, `"rs-1"`, `""`, 1)},
		{"ZeroStart", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":0`, 1)},
		{"ZeroEnd", strings.Replace(valid, `"bucket_id_end":10`, `"bucket_id_end":0`, 1)},
		{"ReversedBounds", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":11`, 1)},
		{"NegativeStart", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":-1`, 1)},
		{"NegativeEnd", strings.Replace(valid, `"bucket_id_end":10`, `"bucket_id_end":-1`, 1)},
		{"FractionalStart", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":1.5`, 1)},
		{"FractionalEnd", strings.Replace(valid, `"bucket_id_end":10`, `"bucket_id_end":10.5`, 1)},
		{"StartOverflow", strings.Replace(valid, `"bucket_id_start":1`, `"bucket_id_start":18446744073709551616`, 1)},
		{"EndOverflow", strings.Replace(valid, `"bucket_id_end":10`, `"bucket_id_end":18446744073709551616`, 1)},
		{"TierMismatch", strings.Replace(valid, `"default"`, `"other"`, 1)},
		{"InvalidRangeAfterValidRange", strings.TrimSuffix(valid, `]`) + `,{}]`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeBucketRanges([]byte(tt.payload), "default")
			require.ErrorContains(t, err, `bucket ranges for tier "default"`)
			assert.Nil(t, got, "an invalid payload must not return partial ranges")
		})
	}
}
