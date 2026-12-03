// Package bucket calculates Picodata bucket IDs from distribution key metadata.
package bucket

import (
	"errors"
	"fmt"

	"github.com/twmb/murmur3"
)

// KeyParameter identifies a bind parameter and its PostgreSQL type.
type KeyParameter struct {
	Index uint16 // 1-based parameter index
	OID   uint32
}

// Bucket holds the distribution key metadata and bind arguments for a calculation.
type Bucket struct {
	dkMeta []KeyParameter
	args   []any
}

// NewBucket creates a Bucket from distribution key metadata and bind arguments.
// Keep dkMeta and args unchanged while using the Bucket.
func NewBucket(dkMeta []KeyParameter, args []any) *Bucket {
	return &Bucket{dkMeta: dkMeta, args: args}
}

type valueEncoder interface {
	encode(oid uint32, arg any) ([]byte, error)
}

func (p KeyParameter) encodeDistributionKeyValue(args []any, e valueEncoder) ([]byte, error) {
	index := int(p.Index)
	if index == 0 || index > len(args) {
		return nil, fmt.Errorf("distribution key parameter index %d out of range for %d arguments", index, len(args))
	}

	encoded, err := e.encode(p.OID, args[index-1])
	if err != nil {
		return nil, fmt.Errorf("distribution key parameter $%d (OID %d): %w", index, p.OID, err)
	}
	return encoded, nil
}

// CalculateID computes the bucket ID from distribution key
// parameters in DKMeta order using Picodata's hashing rules.
//
// It assumes matching parameter OIDs and default pgx prepared-statement
// binding semantics. Unsupported values return an error.
//
// https://git.picodata.io/core/picodata/-/blob/master/doc/adr/2025-09-12-pgproto-query-metadata.md
func (b *Bucket) CalculateID(bucketCount uint64) (uint64, error) {
	// MurmurHash seed used by Picodata's bucket ID calculation.
	const bucketHashSeed uint32 = 13

	if len(b.dkMeta) == 0 {
		return 0, errors.New("distribution key metadata is empty")
	}
	if bucketCount == 0 {
		return 0, errors.New("bucket count must be positive")
	}

	var keyEncoder encoder
	hash := murmur3.SeedNew32(bucketHashSeed)
	for _, param := range b.dkMeta {
		encoded, err := param.encodeDistributionKeyValue(b.args, &keyEncoder)
		if err != nil {
			return 0, err
		}
		_, _ = hash.Write(encoded) // hash.Hash.Write never returns an error.
	}

	return uint64(hash.Sum32())%bucketCount + 1, nil
}
