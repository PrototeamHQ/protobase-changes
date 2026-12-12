package match

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"regexp"
)

// constant is a condition's value. A number compares numerically with the
// column's text read as a number; any other constant compares with the text
// byte by byte, as under the C collation. A boolean is the text Postgres
// writes for it, t or f.
type constant struct {
	text   string
	number *big.Rat
	// integer is number when isInteger: a whole number an int64 holds, which
	// a column's integer text compares with without reading a fraction.
	integer   int64
	isInteger bool
}

// decimal is the shape of a number in Postgres' text format, with an exponent
// of at most four digits so reading one stays cheap. It leaves out NaN and
// Infinity, which compare as unknown.
var decimal = regexp.MustCompile(`^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]{1,4})?$`)

func parseNumber(s string) (*big.Rat, bool) {
	if !decimal.MatchString(s) {
		return nil, false
	}
	return new(big.Rat).SetString(s)
}

// wholeNumber returns n as an int64 when it is a whole number one holds.
func wholeNumber(n *big.Rat) (int64, bool) {
	if !n.IsInt() || !n.Num().IsInt64() {
		return 0, false
	}
	return n.Num().Int64(), true
}

// parseConstant reads a string, number or boolean; ordered refuses a
// boolean, which has no order to compare by.
func parseConstant(raw json.RawMessage, ordered bool) (constant, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return constant{}, fmt.Errorf("%w: %s", ErrCondition, err)
	}
	switch v := v.(type) {
	case string:
		return constant{text: v}, nil
	case json.Number:
		n, ok := parseNumber(v.String())
		if !ok {
			return constant{}, fmt.Errorf("%w: number %s out of range", ErrCondition, v)
		}
		c := constant{number: n}
		c.integer, c.isInteger = wholeNumber(n)
		return c, nil
	case bool:
		if ordered {
			return constant{}, fmt.Errorf("%w: a boolean has no order", ErrCondition)
		}
		if v {
			return constant{text: "t"}, nil
		}
		return constant{text: "f"}, nil
	}
	return constant{}, fmt.Errorf("%w: a constant is a string, number or boolean; is_null tests for null", ErrCondition)
}

// key is the constant as the index looks it up under column.
func (c constant) key(column string) indexKey {
	switch {
	case c.number == nil:
		return indexKey{column: column, kind: textKey, text: c.text}
	case c.isInteger:
		return indexKey{column: column, kind: integerKey, integer: c.integer}
	}
	return indexKey{column: column, kind: fractionKey, text: c.number.RatString()}
}
