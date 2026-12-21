package picodata

import (
	"sync"
	"testing"

	"git.picodata.io/core/drivers/picodata-go/v2/bucket"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseQueryMetadataNotice(t *testing.T) {
	tier := "default"
	for _, tt := range []struct {
		name    string
		message string
		want    preparedStatementMetadata
		valid   bool
	}{
		{
			"DistributionKey",
			`{"query":"INSERT INTO orders VALUES ($1, $2)","tier":"default","dk_meta":[[2,25],[1,20]]}`,
			preparedStatementMetadata{
				Query: "INSERT INTO orders VALUES ($1, $2)", Tier: &tier,
				DKMeta: []bucket.KeyParameter{{Index: 2, OID: 25}, {Index: 1, OID: 20}},
			},
			true,
		},
		{
			"EmptyKey",
			`{"query":"SELECT * FROM orders","tier":"default","dk_meta":[]}`,
			preparedStatementMetadata{Query: "SELECT * FROM orders", Tier: &tier, DKMeta: []bucket.KeyParameter{}},
			true,
		},
		{
			"NullTier",
			`{"query":"SELECT 1","tier":null,"dk_meta":[]}`,
			preparedStatementMetadata{Query: "SELECT 1", DKMeta: []bucket.KeyParameter{}},
			true,
		},
		{"UnrelatedNotice", `relation "orders" already exists, skipping`, preparedStatementMetadata{}, false},
		{"MalformedJSON", `{"query":"INSERT INTO orders VALUES ($1)","dk_meta":[[1,20]`, preparedStatementMetadata{}, false},
		{"MissingKey", `{"query":"SELECT * FROM orders","tier":"default"}`, preparedStatementMetadata{}, false},
		{"PartiallyMalformedKey", `{"query":"INSERT INTO orders VALUES ($1, $2)","tier":"default","dk_meta":[[1,20],[2]]}`, preparedStatementMetadata{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			metadata, ok := parseQueryMetadataNotice(tt.message)
			require.Equal(t, tt.valid, ok)
			assert.Equal(t, tt.want, metadata)
		})
	}
}

func TestQueryMetadataCache(t *testing.T) {
	const (
		sqlA = "INSERT INTO accounts VALUES ($1)"
		sqlB = "SELECT * FROM accounts"
		sqlC = "SELECT * FROM orders"
	)
	tier := "default"
	a := preparedStatementMetadata{Query: sqlA, Tier: &tier, DKMeta: []bucket.KeyParameter{{Index: 1, OID: 20}}}
	b := preparedStatementMetadata{Query: sqlB, Tier: &tier, DKMeta: []bucket.KeyParameter{}}

	t.Run("GetSetEvict", func(t *testing.T) {
		cache := newQueryMetadataCache(2)
		_, ok := cache.Get(sqlA)
		require.False(t, ok)

		cache.Set(a)
		got, ok := cache.Get(sqlA)
		require.True(t, ok)
		assert.Equal(t, a, got)

		cache.Set(b)
		got, ok = cache.Get(sqlB)
		require.True(t, ok, "an empty distribution key is a cache hit")
		assert.Equal(t, b, got)

		newTier := "storage"
		replacement := preparedStatementMetadata{Query: sqlA, Tier: &newTier, DKMeta: []bucket.KeyParameter{{Index: 2, OID: 25}}}
		cache.Set(replacement)
		got, ok = cache.Get(sqlA)
		require.True(t, ok)
		assert.Equal(t, replacement, got)

		cache.Evict(sqlA)
		_, ok = cache.Get(sqlA)
		assert.False(t, ok)
		_, ok = cache.Get(sqlB)
		assert.True(t, ok)
	})

	t.Run("LRU", func(t *testing.T) {
		cache := newQueryMetadataCache(2)
		cache.Set(a)
		cache.Set(b)
		_, ok := cache.Get(sqlA)
		require.True(t, ok)
		cache.Set(preparedStatementMetadata{Query: sqlC})

		_, ok = cache.Get(sqlB)
		assert.False(t, ok)
		_, ok = cache.Get(sqlA)
		assert.True(t, ok)
		_, ok = cache.Get(sqlC)
		assert.True(t, ok)
	})

	t.Run("CopiesValues", func(t *testing.T) {
		cache := newQueryMetadataCache(1)
		inputTier := "default"
		input := preparedStatementMetadata{Query: sqlA, Tier: &inputTier, DKMeta: []bucket.KeyParameter{{Index: 1, OID: 20}}}
		cache.Set(input)
		inputTier = "changed"
		input.DKMeta[0].Index = 2
		input.DKMeta[0].OID = 25

		got, ok := cache.Get(sqlA)
		require.True(t, ok)
		assert.Equal(t, a, got)
		*got.Tier = "changed again"
		got.DKMeta[0] = bucket.KeyParameter{Index: 3, OID: 25}

		got, ok = cache.Get(sqlA)
		require.True(t, ok)
		assert.Equal(t, a, got)
	})
}

func TestQueryMetadataCacheConcurrent(t *testing.T) {
	cache := newQueryMetadataCache(2)
	queries := []string{"SELECT * FROM accounts", "SELECT * FROM orders", "INSERT INTO accounts VALUES ($1)"}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, sql := range queries {
				cache.Set(preparedStatementMetadata{Query: sql})
				cache.Get(sql)
				cache.Evict(sql)
			}
		}()
	}
	wg.Wait()

	metadata := preparedStatementMetadata{Query: queries[0], DKMeta: []bucket.KeyParameter{}}
	cache.Set(metadata)
	got, ok := cache.Get(metadata.Query)
	require.True(t, ok)
	assert.Equal(t, metadata, got)
	cache.Evict(metadata.Query)
	_, ok = cache.Get(metadata.Query)
	assert.False(t, ok)
}
