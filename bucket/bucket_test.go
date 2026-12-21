package bucket_test

import (
	"context"
	"math"
	"math/big"
	"strings"
	"testing"
	"time"

	"git.picodata.io/core/drivers/picodata-go/v2/bucket"
	"git.picodata.io/core/drivers/picodata-go/v2/internal/testenv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCalculateBucketID(t *testing.T) {
	ctx, conn, bucketCount := newBucketTestConn(t)
	coefficient28Digits, ok := new(big.Int).SetString("1234567890123456789012345678", 10)
	require.True(t, ok)

	type bucketCase struct {
		name string
		arg  any
	}

	for _, tt := range []struct {
		sqlType string
		oid     uint32
		cases   []bucketCase
	}{
		{"INTEGER", pgtype.Int8OID, []bucketCase{
			{"MultiByte", int64(123456)},
			{"Negative", int64(-1)},
		}},
		{"TEXT", pgtype.TextOID, []bucketCase{
			{"ASCII", "helloworld"},
			{"UTF8", "Привет"},
		}},
		{"BOOLEAN", pgtype.BoolOID, []bucketCase{
			{"True", true},
			{"False", false},
		}},
		{"UUID", pgtype.UUIDOID, []bucketCase{
			{"String", "0d4d5936-c93a-42c0-905d-1f4c92af496d"},
		}},
		{"DOUBLE", pgtype.Float8OID, []bucketCase{
			{"Integral", 5.0},
			{"Fractional", 3.5},
			{"PositiveSaturation", 1e30},
			{"NegativeSaturation", -1e30},
			{"Infinity", math.Inf(1)},
		}},
		{"DECIMAL", pgtype.NumericOID, []bucketCase{
			{"TextTrailingZeros", "1.00"},
			{"TextPositiveExponent", "1E+2"},
			{"TextNegativeZero", "-0.00"},
			{"BinaryNegativeCoefficient", pgtype.Numeric{Int: big.NewInt(-1234), Exp: -2, Valid: true}},
			{"BinaryTrailingZeros", pgtype.Numeric{Int: big.NewInt(100), Exp: -2, Valid: true}},
			{"BinaryPositiveExponent", pgtype.Numeric{Int: big.NewInt(1), Exp: 2, Valid: true}},
			{"BinaryZeroAtExpansionLimit", pgtype.Numeric{Int: big.NewInt(0), Exp: 27, Valid: true}},
			{"BinaryMaxPrecisionAndScale", pgtype.Numeric{Int: coefficient28Digits, Exp: -28, Valid: true}},
		}},
		{"DATETIME", pgtype.TimestamptzOID, []bucketCase{
			{"WholeSecond", time.Date(2026, 1, 1, 12, 30, 0, 0, time.UTC)},
			{"FractionalWithOffset", pgtype.Timestamptz{
				Time:  time.Date(2026, 1, 1, 15, 30, 0, 123456789, time.FixedZone("UTC+3", 3*60*60)),
				Valid: true,
			}},
			{"BeforeUnixEpoch", time.Unix(-1, 999999999).UTC()},
			{"LowerBound", time.Date(-9999, 1, 1, 0, 0, 0, 0, time.UTC)},
			// The last supported UTC microsecond is in local year 10000.
			{"UpperBound", time.Date(10000, 1, 1, 0, 59, 59, 999999000, time.FixedZone("UTC+1", 3600))},
		}},
	} {
		t.Run(tt.sqlType, func(t *testing.T) {
			table := "test_bucket_" + strings.ToLower(tt.sqlType)
			createBucketTestTable(t, ctx, conn, table,
				"(id INTEGER PRIMARY KEY, value "+tt.sqlType+" NOT NULL) USING MEMTX DISTRIBUTED BY (value)")

			dkMeta := []bucket.KeyParameter{{Index: 2, OID: tt.oid}}
			for i, tc := range tt.cases {
				t.Run(tc.name, func(t *testing.T) {
					id := int64(i + 1)
					args := []any{id, tc.arg}
					_, err := conn.Exec(ctx, "INSERT INTO "+table+" (id, value) VALUES ($1, $2)", args...)
					require.NoError(t, err)

					var serverBucketID uint64
					err = conn.QueryRow(ctx, "SELECT bucket_id FROM "+table+" WHERE id = $1", id).Scan(&serverBucketID)
					require.NoError(t, err)

					b := bucket.NewBucket(dkMeta, args)
					bucketID, err := b.CalculateID(bucketCount)
					require.NoError(t, err)
					assert.Equal(t, serverBucketID, bucketID)
				})
			}
		})
	}
}

func TestCalculateBucketIDComposite(t *testing.T) {
	ctx, conn, bucketCount := newBucketTestConn(t)
	const table = "test_bucket_composite"
	createBucketTestTable(t, ctx, conn, table,
		"(id INTEGER PRIMARY KEY, k1 INTEGER NOT NULL, k2 INTEGER NOT NULL, k3 TEXT NOT NULL) "+
			"USING MEMTX DISTRIBUTED BY (k1, k2, k3)")

	const id int64 = 42
	args := []any{int64(-559038801), id, int64(1), "helloworld"}
	dkMeta := []bucket.KeyParameter{
		{Index: 3, OID: pgtype.Int8OID},
		{Index: 1, OID: pgtype.Int8OID},
		{Index: 4, OID: pgtype.TextOID},
	}
	_, err := conn.Exec(ctx, "INSERT INTO "+table+" (k2, id, k1, k3) VALUES ($1, $2, $3, $4)", args...)
	require.NoError(t, err)

	var serverBucketID uint64
	err = conn.QueryRow(ctx, "SELECT bucket_id FROM "+table+" WHERE id = $1", id).Scan(&serverBucketID)
	require.NoError(t, err)

	b := bucket.NewBucket(dkMeta, args)
	bucketID, err := b.CalculateID(bucketCount)
	require.NoError(t, err)
	assert.Equal(t, serverBucketID, bucketID)

	bucketID, err = b.CalculateID(1)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), bucketID)
}

func TestCalculateBucketIDErrors(t *testing.T) {
	const bucketCount = 3000
	integerKey := []bucket.KeyParameter{{Index: 1, OID: pgtype.Int8OID}}
	decimalKey := []bucket.KeyParameter{{Index: 1, OID: pgtype.NumericOID}}
	datetimeKey := []bucket.KeyParameter{{Index: 1, OID: pgtype.TimestamptzOID}}
	for _, tt := range []struct {
		name        string
		dkMeta      []bucket.KeyParameter
		args        []any
		bucketCount uint64
	}{
		{"EmptyMetadata", nil, []any{int64(1)}, bucketCount},
		{"ZeroBucketCount", integerKey, []any{int64(1)}, 0},
		{"ZeroIndex", []bucket.KeyParameter{{Index: 0, OID: pgtype.Int8OID}}, []any{int64(1)}, bucketCount},
		{"IndexOutOfRange", []bucket.KeyParameter{{Index: 2, OID: pgtype.Int8OID}}, []any{int64(1)}, bucketCount},
		{"UnsupportedOID", []bucket.KeyParameter{{Index: 1, OID: pgtype.JSONBOID}}, []any{"{}"}, bucketCount},
		{"Null", integerKey, []any{nil}, bucketCount},
		{
			"InvalidUUIDSeparators",
			[]bucket.KeyParameter{{Index: 1, OID: pgtype.UUIDOID}},
			[]any{"0d4d5936_c93a-42c0-905d-1f4c92af496d"},
			bucketCount,
		},
		{"NaNDouble", []bucket.KeyParameter{{Index: 1, OID: pgtype.Float8OID}}, []any{math.NaN()}, bucketCount},
		{"TextDecimalOverflow", decimalKey, []any{"1E+100"}, bucketCount},
		{"BinaryDecimalPrecisionOverflow", decimalKey, []any{pgtype.Numeric{Int: big.NewInt(1), Exp: 28, Valid: true}}, bucketCount},
		{"BinaryDecimalScaleOverflow", decimalKey, []any{pgtype.Numeric{Int: big.NewInt(1), Exp: -29, Valid: true}}, bucketCount},
		{"BinaryDecimalZeroBeyondExpansionLimit", decimalKey, []any{pgtype.Numeric{Int: big.NewInt(0), Exp: 28, Valid: true}}, bucketCount},
		{"InfiniteDatetime", datetimeKey, []any{pgtype.Timestamptz{InfinityModifier: pgtype.Infinity, Valid: true}}, bucketCount},
		{
			"DatetimeOutOfRange",
			datetimeKey,
			[]any{time.Date(9999, 12, 31, 23, 0, 0, 0, time.FixedZone("UTC-1", -3600))},
			bucketCount,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := bucket.NewBucket(tt.dkMeta, tt.args)
			bucketID, err := b.CalculateID(tt.bucketCount)
			require.Error(t, err)
			assert.Zero(t, bucketID)
		})
	}
}

func newBucketTestConn(t *testing.T) (context.Context, *pgx.Conn, uint64) {
	t.Helper()
	testenv.RequireCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	cluster := testenv.WaitReady(t, ctx, 1, 1)

	// The test tables are distributed in the default tier.
	bucketCount := cluster.BucketCounts["default"]
	require.NotZero(t, bucketCount)

	config, err := pgx.ParseConfig(testenv.URI())
	require.NoError(t, err)
	// Use prepared-statement binding even when PICODATA_TEST_CONN overrides the mode.
	config.DefaultQueryExecMode = pgx.QueryExecModeCacheStatement
	conn, err := pgx.ConnectConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close(context.Background())) })
	return ctx, conn, bucketCount
}

func createBucketTestTable(t *testing.T, ctx context.Context, conn *pgx.Conn, table, definition string) {
	t.Helper()
	_, err := conn.Exec(ctx, "CREATE TABLE "+table+" "+definition)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := conn.Exec(cleanupCtx, "DROP TABLE IF EXISTS "+table)
		assert.NoError(t, err)
	})
}
