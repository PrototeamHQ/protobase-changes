package match

import (
	"cmp"
	"math/big"
	"strconv"
	"strings"
)

// operand is a column's text as constants compare with it. A number constant
// needs the text read as a number: it is read once, however many constants
// compare with it, such as an IN's, and as a whole number when it is one an
// int64 holds, which most keys are, rather than as a fraction.
type operand struct {
	text string
	kind operandKind
	// integer is the text as a whole number, for wholeText.
	integer int64
	// fraction is the text as a number, for fractionText, or for wholeText
	// once a constant that is no whole number needed it.
	fraction *big.Rat
}

type operandKind uint8

const (
	unread operandKind = iota
	wholeText
	fractionText
	notANumber
)

func (o *operand) read() {
	if o.kind != unread {
		return
	}
	if i, err := strconv.ParseInt(o.text, 10, 64); err == nil {
		o.kind, o.integer = wholeText, i
		return
	}
	n, ok := parseNumber(o.text)
	if !ok {
		o.kind = notANumber
		return
	}
	o.kind, o.fraction = fractionText, n
	// A whole number written as a fraction, such as 7.0, looks up as one.
	if i, ok := wholeNumber(n); ok {
		o.kind, o.integer = wholeText, i
	}
}

// compare orders the text against c. ok is false when the text is no
// number while c is one.
func (o *operand) compare(c constant) (int, bool) {
	if c.number == nil {
		return strings.Compare(o.text, c.text), true
	}
	o.read()
	switch {
	case o.kind == notANumber:
		return 0, false
	case o.kind == wholeText && c.isInteger:
		return cmp.Compare(o.integer, c.integer), true
	case o.fraction == nil:
		o.fraction = new(big.Rat).SetInt64(o.integer)
	}
	return o.fraction.Cmp(c.number), true
}

// numberKey is the key a number constant equal to the text is looked up
// under; ok is false when the text is no number.
func (o *operand) numberKey(column string) (indexKey, bool) {
	o.read()
	switch o.kind {
	case wholeText:
		return indexKey{column: column, kind: integerKey, integer: o.integer}, true
	case fractionText:
		return indexKey{column: column, kind: fractionKey, text: o.fraction.RatString()}, true
	}
	return indexKey{}, false
}
