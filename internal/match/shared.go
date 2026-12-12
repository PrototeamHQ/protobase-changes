package match

import (
	"cmp"
	"slices"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// Owned is a tag of one owner's subscription.
type Owned struct {
	Owner string
	Tag
}

type sharedEntry struct {
	owner string
	sub   Subscription
	// keys are what it is looked up by; none when every change tests it.
	keys []indexKey
	// terms is what one test of it counts, at least one.
	terms uint64
	// mark is the match that last tested it, so one found twice counts once.
	mark uint64
}

// sharedResource holds one resource's subscriptions of every owner. Each is
// looked up by one equality or IN it requires, and only those without one
// are tested against every change.
type sharedResource struct {
	all    map[*sharedEntry]bool
	scan   map[*sharedEntry]bool
	lookup map[indexKey]map[*sharedEntry]bool
	// columns counts the subscriptions looked up by each column.
	columns map[string]int
	// required counts the subscriptions that require each key, looked up
	// by it or not.
	required map[indexKey]int
}

func newSharedResource() *sharedResource {
	return &sharedResource{all: map[*sharedEntry]bool{}, scan: map[*sharedEntry]bool{},
		lookup: map[indexKey]map[*sharedEntry]bool{}, columns: map[string]int{}, required: map[indexKey]int{}}
}

// Shared finds, among the subscriptions of many owners, those a change
// concerns, by one hash lookup per indexed column of the changed row rather
// than a test of every owner's subscriptions. Owners come and go. It is not
// safe for concurrent use.
type Shared struct {
	resources map[string]*sharedResource
	owners    map[string][]*sharedEntry
	// matches counts the matches made, each one's mark.
	matches uint64
	// tests counts the terms of the subscriptions the matches tested.
	tests uint64
}

func NewShared() *Shared {
	return &Shared{resources: map[string]*sharedResource{}, owners: map[string][]*sharedEntry{}}
}

// Add indexes the subscriptions of owner, which has none yet.
func (s *Shared) Add(owner string, subs []Subscription) {
	for _, sub := range subs {
		r := s.resources[sub.Resource]
		if r == nil {
			r = newSharedResource()
			s.resources[sub.Resource] = r
		}
		e := &sharedEntry{owner: owner, sub: sub, terms: uint64(max(1, Terms(sub.Where)))}
		r.all[e] = true
		s.owners[owner] = append(s.owners[owner], e)
		terms := anchors(sub.Where)
		for _, term := range terms {
			for _, v := range term.values {
				r.required[v.key(term.column)]++
			}
		}
		term := r.leastShared(terms)
		if term == nil {
			r.scan[e] = true
			continue
		}
		r.columns[term.column]++
		for _, v := range term.values {
			key := v.key(term.column)
			e.keys = append(e.keys, key)
			if r.lookup[key] == nil {
				r.lookup[key] = map[*sharedEntry]bool{}
			}
			r.lookup[key][e] = true
		}
	}
}

// leastShared is the term whose keys the fewest subscriptions require, so a
// change finds the fewest candidates by it: for example a page's channel
// rather than the workspace every page shares. The first such term wins a
// tie.
func (r *sharedResource) leastShared(terms []*Condition) *Condition {
	var best *Condition
	bestCount := 0
	for _, term := range terms {
		count := 0
		for _, v := range term.values {
			count += r.required[v.key(term.column)]
		}
		if best == nil || count < bestCount {
			best, bestCount = term, count
		}
	}
	return best
}

// Remove drops every subscription of owner.
func (s *Shared) Remove(owner string) {
	for _, e := range s.owners[owner] {
		r := s.resources[e.sub.Resource]
		delete(r.all, e)
		delete(r.scan, e)
		for _, term := range anchors(e.sub.Where) {
			for _, v := range term.values {
				key := v.key(term.column)
				if r.required[key]--; r.required[key] == 0 {
					delete(r.required, key)
				}
			}
		}
		if len(e.keys) > 0 {
			column := e.keys[0].column
			if r.columns[column]--; r.columns[column] == 0 {
				delete(r.columns, column)
			}
		}
		for _, key := range e.keys {
			delete(r.lookup[key], e)
			if len(r.lookup[key]) == 0 {
				delete(r.lookup, key)
			}
		}
		if len(r.all) == 0 {
			delete(s.resources, e.sub.Resource)
		}
	}
	delete(s.owners, owner)
}

// Match appends to into a tag for each subscription the change of a row of
// the resource concerns, as Index.Match finds them, ordered by owner and
// then by subscription. It allocates nothing once into holds them all, so a
// caller passes the same slice, emptied, for each change.
func (s *Shared) Match(resource string, c *change.Change, into []Owned) []Owned {
	r := s.resources[resource]
	if r == nil {
		return into
	}
	start := len(into)
	if c.Operation == change.Truncate {
		for e := range r.all {
			into = append(into, Owned{Owner: e.owner, Tag: Tag{ID: e.sub.ID, Effect: Leave}})
		}
		s.tests += uint64(len(r.all))
		return sortOwned(into, start)
	}

	s.matches++
	mark := s.matches
	before, after := oldView(c), newView(c)
	test := func(e *sharedEntry) {
		if e.mark == mark {
			return
		}
		e.mark = mark
		s.tests += e.terms
		if effect, ok := effectOf(e.sub.membership(before), e.sub.membership(after)); ok {
			into = append(into, Owned{Owner: e.owner, Tag: Tag{ID: e.sub.ID, Effect: effect}})
		}
	}
	for e := range r.scan {
		test(e)
	}
	for _, row := range [2]*view{before, after} {
		r.eachColumn(row, func(column string) {
			keys, n := rowKeys(column, row)
			for _, key := range keys[:n] {
				for e := range r.lookup[key] {
					test(e)
				}
			}
		})
	}
	return sortOwned(into, start)
}

// eachColumn calls f with each column the resource's subscriptions are
// looked up by that row may hold a value of. It goes through the fewer of
// row's columns and those, so a change costs no more lookups than it has
// columns, however many columns the subscriptions name.
func (r *sharedResource) eachColumn(row *view, f func(column string)) {
	if row == nil {
		return
	}
	if len(row.row) >= len(r.columns) {
		for column := range r.columns {
			f(column)
		}
		return
	}
	for column := range row.row {
		if r.columns[column] > 0 {
			f(column)
		}
	}
}

// Tests counts the terms of the subscriptions Match tested, as Terms
// counts them, over all its matches: the work it did, whether or not they
// matched. Removing every row of a truncate counts one for each.
func (s *Shared) Tests() uint64 { return s.tests }

func sortOwned(tags []Owned, start int) []Owned {
	slices.SortFunc(tags[start:], func(a, b Owned) int { return cmp.Or(cmp.Compare(a.Owner, b.Owner), a.ID-b.ID) })
	return tags
}
