package bucket

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/vmihailenco/msgpack/v5"
)

type encoder struct {
	typeMap *pgtype.Map
	builder pgx.ExtendedQueryBuilder
}

// encode returns bytes valid until the next call on e.
func (e *encoder) encode(oid uint32, arg any) ([]byte, error) {
	// Encode DECIMAL and DATETIME directly to match server-side bind decoding.
	switch oid {
	case pgtype.NumericOID:
		return encodeDecimal(arg)
	case pgtype.TimestamptzOID:
		return encodeDatetime(arg)
	case pgtype.Int8OID:
		var value int64
		if err := e.scanBindValue(oid, arg, &value); err != nil {
			return nil, err
		}
		var buf bytes.Buffer
		err := msgpack.NewEncoder(&buf).EncodeInt(value)
		return buf.Bytes(), err
	case pgtype.Float8OID:
		var value float64
		if err := e.scanBindValue(oid, arg, &value); err != nil {
			return nil, err
		}
		return encodeDouble(value)
	case pgtype.TextOID:
		_, payload, err := e.bindValue(oid, arg)
		if err != nil {
			return nil, err
		}
		// Picodata hashes raw UTF-8 bytes without a MessagePack string header.
		if !utf8.Valid(payload) {
			return nil, errors.New("invalid UTF-8 TEXT value")
		}
		return payload, nil
	case pgtype.BoolOID:
		var value bool
		if err := e.scanBindValue(oid, arg, &value); err != nil {
			return nil, err
		}
		if value {
			return []byte{0xc3}, nil
		}
		return []byte{0xc2}, nil
	case pgtype.UUIDOID:
		format, payload, err := e.bindValue(oid, arg)
		if err != nil {
			return nil, err
		}
		// pgtype skips the separator positions in 36-byte UUIDs. Picodata requires hyphens there.
		if format == pgtype.TextFormatCode && len(payload) == 36 {
			if payload[8] != '-' || payload[13] != '-' ||
				payload[18] != '-' || payload[23] != '-' {
				return nil, errors.New("invalid UUID separators")
			}
		}
		var value pgtype.UUID
		if err := e.typeMap.Scan(oid, format, payload, &value); err != nil {
			return nil, err
		}
		// MessagePack fixext16 followed by the UUID extension type.
		return append([]byte{0xd8, 0x02}, value.Bytes[:]...), nil
	default:
		return nil, fmt.Errorf("unsupported OID %d", oid)
	}
}

// bindValue uses pgx's prepared-statement binding to convert the argument and choose its format.
func (e *encoder) bindValue(oid uint32, arg any) (int16, []byte, error) {
	if e.typeMap == nil {
		e.typeMap = pgtype.NewMap()
	}

	description := pgconn.StatementDescription{ParamOIDs: []uint32{oid}}
	if err := e.builder.Build(e.typeMap, &description, []any{arg}); err != nil {
		return 0, nil, fmt.Errorf("encode bind value: %w", err)
	}
	format, payload := e.builder.ParamFormats[0], e.builder.ParamValues[0]
	if payload == nil {
		return 0, nil, errors.New("NULL distribution key value is unsupported")
	}
	if format != pgtype.TextFormatCode && format != pgtype.BinaryFormatCode {
		return 0, nil, fmt.Errorf("unsupported parameter format %d", format)
	}
	return format, payload, nil
}

func (e *encoder) scanBindValue(oid uint32, arg, dest any) error {
	format, payload, err := e.bindValue(oid, arg)
	if err != nil {
		return err
	}
	return e.typeMap.Scan(oid, format, payload, dest)
}

// encodeDatetime encodes DATETIME according to Picodata's
// binary TIMESTAMPTZ semantics.
func encodeDatetime(arg any) ([]byte, error) {
	var t time.Time
	switch value := arg.(type) {
	case time.Time:
		t = value
	case pgtype.Timestamptz:
		if !value.Valid || value.InfinityModifier != pgtype.Finite {
			return nil, errors.New("invalid or non-finite DATETIME")
		}
		t = value.Time
	default:
		return nil, fmt.Errorf("unsupported DATETIME argument type %T", arg)
	}

	// Picodata's binary TIMESTAMPTZ decoder supports UTC years
	// from -9999 to 9999.
	// https://git.picodata.io/core/picodata/-/blob/46530baf62fc1fd47892c1344d3301a2bdada475/src/pgproto/value.rs#L239-247
	const (
		minYear = -9999
		maxYear = 9999
	)

	year := t.UTC().Year()
	if year < minYear || year > maxYear {
		return nil, errors.New("DATETIME is outside Picodata's binary TIMESTAMPTZ range")
	}

	// Match the microsecond precision of pgx's binary TIMESTAMPTZ codec.
	nsec := uint32(t.Truncate(time.Microsecond).Nanosecond())
	seconds := t.Unix()

	// DATETIME uses fixext8 when the fraction and UTC timezone fields are zero.
	const datetimeExtID = 0x04
	if nsec == 0 {
		return binary.LittleEndian.AppendUint64([]byte{0xd7, datetimeExtID}, uint64(seconds)), nil
	}

	encoded := binary.LittleEndian.AppendUint64([]byte{0xd8, datetimeExtID}, uint64(seconds))
	encoded = binary.LittleEndian.AppendUint32(encoded, nsec)
	return append(encoded, 0, 0, 0, 0), nil // Zero UTC offset and timezone index.
}

func encodeDouble(value float64) ([]byte, error) {
	if math.IsNaN(value) {
		return nil, errors.New("NaN DOUBLE distribution key value is unsupported")
	}
	// Picodata hashes fractional DOUBLEs and infinities as raw big-endian
	// IEEE 754 bytes without a MessagePack float marker.
	if math.IsInf(value, 0) || math.Trunc(value) != value {
		return binary.BigEndian.AppendUint64(nil, math.Float64bits(value)), nil
	}

	// Picodata saturates integral DOUBLEs to int64. The float64 conversion
	// of MaxInt64 rounds up to 2^63, so that value is already out of range.
	const int64Limit = 1 << 63
	var integer int64
	switch {
	case value >= int64Limit:
		integer = math.MaxInt64
	case value < -int64Limit:
		integer = math.MinInt64
	default:
		integer = int64(value)
	}

	var buf bytes.Buffer
	err := msgpack.NewEncoder(&buf).EncodeInt(integer)
	return buf.Bytes(), err
}
