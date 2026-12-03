package bucket

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/vmihailenco/msgpack/v5"
)

func encodeDecimal(arg any) ([]byte, error) {
	var digits string
	var scale int
	var negative bool
	var err error
	switch value := arg.(type) {
	case string:
		digits, scale, negative, err = decimalTextParts(value)
	case pgtype.Numeric:
		digits, scale, negative, err = decimalNumericParts(value)
	default:
		return nil, fmt.Errorf("unsupported DECIMAL argument type %T", arg)
	}
	if err != nil {
		return nil, err
	}
	return packDecimal(digits, scale, negative)
}

// packDecimal encodes a decimal coefficient, scale, and sign
// into MessagePack extension format used by Picodata.
func packDecimal(digits string, scale int, negative bool) ([]byte, error) {
	const decimalExtID = 0x01

	// The last BCD nibble is 0xC for a positive sign and 0xD for a negative sign.
	signNibble := "c"
	if negative {
		signNibble = "d"
	}

	// Pad to an even number of nibbles, including the sign.
	if len(digits)%2 == 0 {
		digits = "0" + digits
	}

	bcd, err := hex.DecodeString(digits + signNibble)
	if err != nil {
		return nil, fmt.Errorf("pack DECIMAL digits: %w", err)
	}

	var packedScale bytes.Buffer
	if err := msgpack.NewEncoder(&packedScale).EncodeInt(int64(scale)); err != nil {
		return nil, err
	}

	// collect MessagePack
	var encoded bytes.Buffer
	payloadLength := packedScale.Len() + len(bcd)
	if err := msgpack.NewEncoder(&encoded).EncodeExtHeader(decimalExtID, payloadLength); err != nil {
		return nil, err
	}
	_, _ = encoded.Write(packedScale.Bytes())
	_, _ = encoded.Write(bcd)
	return encoded.Bytes(), nil
}

// decimalTextParts extracts the coefficient, scale, and sign from
// a TEXT DECIMAL value, preserving its representation for hashing.
func decimalTextParts(payload string) (digits string, scale int, negative bool, err error) {
	// Picodata DECIMAL supports up to 38 digits of precision.
	// https://docs.picodata.io/picodata/stable/reference/sql_types/#decimal
	const maxPrecision = 38

	// Parse the TEXT representation directly to preserve signed zero,
	// trailing zeros, and scientific notation for hashing.
	negative = strings.HasPrefix(payload, "-")
	if negative || strings.HasPrefix(payload, "+") {
		payload = payload[1:]
	}

	// Extract the optional base-10 exponent from scientific notation.
	var exponent int64
	if exponentIndex := strings.IndexAny(payload, "eE"); exponentIndex >= 0 {
		exponentText := payload[exponentIndex+1:]
		parsedExponent, err := strconv.ParseInt(exponentText, 10, 32)
		if err != nil {
			return "", 0, false, fmt.Errorf("invalid DECIMAL exponent: %w", err)
		}
		exponent = parsedExponent
		payload = payload[:exponentIndex]
	}

	// Build the coefficient by removing the decimal point and leading
	// zeros, preserving trailing zeros.
	whole, fraction, _ := strings.Cut(payload, ".")
	if len(whole)+len(fraction) == 0 {
		return "", 0, false, errors.New("DECIMAL has no digits")
	}
	digits = strings.TrimLeft(whole+fraction, "0")
	for i := range len(digits) {
		if digits[i] < '0' || digits[i] > '9' {
			return "", 0, false, errors.New("invalid DECIMAL digit")
		}
	}
	if digits == "" {
		digits = "0"
	}

	// Adjust the fractional scale by the scientific notation exponent.
	decimalScale := int64(len(fraction)) - exponent
	integerDigits := int64(len(digits)) - decimalScale

	// Conservatively reject values that may require server-side rounding or clamping.
	if len(digits) > maxPrecision || decimalScale > maxPrecision || integerDigits > maxPrecision {
		return "", 0, false, errors.New("TEXT DECIMAL exceeds Picodata precision or scale")
	}
	return digits, int(decimalScale), negative, nil
}

// decimalNumericParts extracts the coefficient, scale, and sign
// from pgtype.Numeric, matching Picodata's binary NUMERIC semantics.
func decimalNumericParts(value pgtype.Numeric) (digits string, scale int, negative bool, err error) {
	const (
		// A conservative precision limit for the server's 96-bit coefficient.
		maxPrecision = 28

		// Maximum scale supported by Picodata's binary NUMERIC decoder.
		maxScale = 28
	)

	if !value.Valid || value.Int == nil || value.NaN || value.InfinityModifier != pgtype.Finite {
		return "", 0, false, errors.New("invalid or non-finite BINARY DECIMAL")
	}

	exponent := value.Exp
	if exponent < -maxScale {
		return "", 0, false, errors.New("BINARY DECIMAL scale exceeds 28 digits")
	}
	// Negative exponents determine the scale, positive exponents
	// are expanded into the coefficient.
	scale = int(max(-exponent, 0))
	trailingZeros := int(max(exponent, 0))

	coefficientSign := value.Int.Sign()
	digits = strings.TrimPrefix(value.Int.String(), "-")

	// Check precision before expansion, including zero coefficients:
	// large positive exponents can overflow the server's binary decoder.
	if trailingZeros > maxPrecision-len(digits) {
		return "", 0, false, errors.New("BINARY DECIMAL coefficient exceeds 28 digits")
	}

	// Normalize zero while preserving its fractional scale.
	if coefficientSign == 0 {
		return "0", scale, false, nil
	}

	return digits + strings.Repeat("0", trailingZeros),
		scale, coefficientSign < 0, nil
}
