package match

import (
	"slices"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// Subscription asks for the changes of one resource's rows that meet Where,
// or of every row when Where is nil.
type Subscription struct {
	ID       int
	Resource string
	Where    *Condition
}

type entry struct {
	Subscription
	// position orders matches as the subscriptions were given.
	position int
}

// indexKey is one column's value as an equality states it: as text, as a
// whole number, or as any other number in its canonical form.
type indexKey struct {
	column  string
	kind    keyKind
	integer int64
	text    string
}

type keyKind uint8

const (
	textKey keyKind = iota
	integerKey
	fractionKey
)

// resource holds one resource's subscriptions. One that requires a column to
// equal a constant is found by hash lookup of that column's value; only the
// rest are tested against every change.
type resource struct {
	entries []*entry
	scan    []*entry
	columns []string
	lookup  map[indexKey][]*entry
}

// Index finds the subscriptions a change concerns. It does not change once
// made, so it is safe for concurrent use.
type Index struct {
	resources map[string]*resource
}

func NewIndex(subs []Subscription) *Index {
	ix := &Index{resources: map[string]*resource{}}
	for i, sub := range subs {
		r := ix.resources[sub.Resource]
		if r == nil {
			r = &resource{lookup: map[indexKey][]*entry{}}
			ix.resources[sub.Resource] = r
		}
		e := &entry{Subscription: sub, position: i}
		r.entries = append(r.entries, e)

		column, values, ok := anchor(sub.Where)
		if !ok {
			r.scan = append(r.scan, e)
			continue
		}
		if !slices.Contains(r.columns, column) {
			r.columns = append(r.columns, column)
		}
		for _, v := range values {
			r.lookup[v.key(column)] = append(r.lookup[v.key(column)], e)
		}
	}
	return ix
}

// Has reports whether any subscription is to the resource.
func (ix *Index) Has(resource string) bool { return ix.resources[resource] != nil }

// anchor finds an equality or IN that the whole condition requires: the
// first equality among the conditions joined by AND at its top, else the
// first IN.
func anchor(c *Condition) (string, []constant, bool) {
	var in *Condition
	for _, term := range anchors(c) {
		if term.op == opEq {
			return term.column, term.values, true
		}
		if in == nil {
			in = term
		}
	}
	if in == nil {
		return "", nil, false
	}
	return in.column, in.values, true
}

// LookedUp reports whether a subscription of where is found by a lookup of
// a changed row's value, rather than tested against every change of its
// resource: whether where requires a column to equal a value, through eq or
// in joined by and at its top.
func LookedUp(where *Condition) bool { return len(anchors(where)) > 0 }

// Terms counts what one test of where may compare: one for each condition,
// and one for each value an in lists. A subscription of every row has none.
func Terms(where *Condition) int {
	if where == nil {
		return 0
	}
	n := 1
	if where.op == opIn {
		n = len(where.values)
	}
	for _, child := range where.children {
		n += Terms(child)
	}
	return n
}

// anchors are the equalities and INs among the conditions joined by AND at
// the top of c, each of which the whole condition requires.
func anchors(c *Condition) []*Condition {
	if c == nil {
		return nil
	}
	var out []*Condition
	for _, term := range conjuncts(c, nil) {
		if term.op == opEq || term.op == opIn {
			out = append(out, term)
		}
	}
	return out
}

func conjuncts(c *Condition, into []*Condition) []*Condition {
	if c.op != opAnd {
		return append(into, c)
	}
	for _, child := range c.children {
		into = conjuncts(child, into)
	}
	return into
}

// candidates are the subscriptions the old or the new row may meet: those
// without an equality, and those whose equality one of the rows meets.
func (r *resource) candidates(rows ...*view) []*entry {
	found := map[*entry]bool{}
	for _, e := range r.scan {
		found[e] = true
	}
	for _, column := range r.columns {
		for _, row := range rows {
			keys, n := rowKeys(column, row)
			for _, key := range keys[:n] {
				for _, e := range r.lookup[key] {
					found[e] = true
				}
			}
		}
	}
	out := make([]*entry, 0, len(found))
	for e := range found {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b *entry) int { return a.position - b.position })
	return out
}

// rowKeys are the keys the row's value of column is looked up by: as text,
// and as a number when it reads as one. n counts them.
func rowKeys(column string, row *view) (keys [2]indexKey, n int) {
	if row == nil {
		return keys, 0
	}
	v, ok := row.get(column)
	if !ok || v.Kind != change.Text {
		return keys, 0
	}
	keys[0] = indexKey{column: column, kind: textKey, text: v.Text}
	o := operand{text: v.Text}
	if key, ok := o.numberKey(column); ok {
		keys[1] = key
		return keys, 2
	}
	return keys, 1
}
