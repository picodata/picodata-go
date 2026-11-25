package picodata

import (
	"container/list"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	defaultQueryMetadataCapacity = 512
	stmtInvalidatedSQLState      = "42999"
)

// preparedStatementMetadata describes the distribution key of a parsed SQL
// query. Tier is nil if unknown; an empty DKMeta is valid metadata.
type preparedStatementMetadata struct {
	Query  string
	Tier   *string
	DKMeta []distributionKeyParameter
}

// distributionKeyParameter identifies a bind parameter and its PostgreSQL type.
type distributionKeyParameter struct {
	Index uint16 // 1-based parameter index
	OID   uint32
}

// parseQueryMetadataNotice ignores unrelated notices and malformed metadata.
func parseQueryMetadataNotice(message string) (preparedStatementMetadata, bool) {
	var payload struct {
		Query  *string           `json:"query"`
		Tier   *string           `json:"tier"`
		DKMeta []json.RawMessage `json:"dk_meta"`
	}

	if json.Unmarshal([]byte(message), &payload) != nil || payload.Query == nil || payload.DKMeta == nil {
		return preparedStatementMetadata{}, false
	}

	metadata := preparedStatementMetadata{
		Query:  *payload.Query,
		Tier:   payload.Tier,
		DKMeta: make([]distributionKeyParameter, 0, len(payload.DKMeta)),
	}

	for _, raw := range payload.DKMeta {
		var pair []uint32

		if json.Unmarshal(raw, &pair) != nil ||
			len(pair) != 2 ||
			pair[0] == 0 || pair[0] > math.MaxUint16 ||
			pair[1] == 0 {
			return preparedStatementMetadata{}, false
		}

		metadata.DKMeta = append(metadata.DKMeta,
			distributionKeyParameter{
				Index: uint16(pair[0]),
				OID:   pair[1],
			},
		)
	}

	return metadata, true
}

func isStmtInvalidatedError(err error) bool {
	var pgErr *pgconn.PgError

	return errors.As(err, &pgErr) && pgErr != nil && pgErr.Code == stmtInvalidatedSQLState
}

// queryMetadataCache is a bounded, concurrency-safe LRU keyed by exact SQL text.
// It copies metadata on insertion and retrieval so callers cannot mutate cached
// slices or tier values outside the lock. Its zero value stores no entries.
type queryMetadataCache struct {
	mu       sync.Mutex
	capacity int
	entries  map[string]*list.Element
	lru      list.List
}

func newQueryMetadataCache(capacity int) *queryMetadataCache {
	return &queryMetadataCache{
		capacity: capacity,
		entries:  make(map[string]*list.Element),
	}
}

// onMetadataNotice can be bound to a connection without retaining the router.
func (c *queryMetadataCache) onMetadataNotice(notice *pgconn.Notice) {
	if metadata, ok := parseQueryMetadataNotice(notice.Message); ok {
		c.Set(metadata)
	}
}

func cloneQueryMetadata(metadata preparedStatementMetadata) preparedStatementMetadata {
	metadata.DKMeta = slices.Clone(metadata.DKMeta)
	if metadata.Tier != nil {
		tier := *metadata.Tier
		metadata.Tier = &tier
	}

	return metadata
}

// Get returns metadata and whether it was cached, refreshing its LRU position.
// A cached empty distribution key is a hit, distinct from missing metadata.
func (c *queryMetadataCache) Get(sql string) (preparedStatementMetadata, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	element, ok := c.entries[sql]
	if !ok {
		return preparedStatementMetadata{}, false
	}

	c.lru.MoveToFront(element)

	return cloneQueryMetadata(element.Value.(preparedStatementMetadata)), true
}

// Set inserts or replaces metadata, evicting the least recently used entry
// when the capacity is exceeded. A nonpositive capacity disables storage.
func (c *queryMetadataCache) Set(metadata preparedStatementMetadata) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.capacity <= 0 {
		return
	}

	metadata = cloneQueryMetadata(metadata)

	if element, ok := c.entries[metadata.Query]; ok {
		element.Value = metadata
		c.lru.MoveToFront(element)

		return
	}

	c.entries[metadata.Query] = c.lru.PushFront(metadata)

	if c.lru.Len() > c.capacity {
		oldest := c.lru.Back()
		delete(c.entries, oldest.Value.(preparedStatementMetadata).Query)
		c.lru.Remove(oldest)
	}
}

// Evict removes metadata for sql. Missing entries are ignored.
func (c *queryMetadataCache) Evict(sql string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if element, ok := c.entries[sql]; ok {
		delete(c.entries, sql)
		c.lru.Remove(element)
	}
}
