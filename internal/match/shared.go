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
	// mark is the match that last found it, so one found twice counts once.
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

// Shared finds, among the subscriptions of many owners, those a change
// concerns, by one hash lookup per indexed column of the changed row rather
// than by testing every owner's subscriptions. Owners come and go; it is not
// safe for concurrent use.
type Shared struct {
	resources map[string]*sharedResource
	owners    map[string][]*sharedEntry
	// matches counts the matches made, each one's mark.
	matches uint64
}

func NewShared() *Shared {
	return &Shared{resources: map[string]*sharedResource{}, owners: map[string][]*sharedEntry{}}
}

// Add indexes the subscriptions of owner, which has none yet.
func (s *Shared) Add(owner string, subs []Subscription) {
	for _, sub := range subs {
		r := s.resources[sub.Resource]
		if r == nil {
			r = &sharedResource{all: map[*sharedEntry]bool{}, scan: map[*sharedEntry]bool{},
				lookup: map[indexKey]map[*sharedEntry]bool{}, columns: map[string]int{}, required: map[indexKey]int{}}
			s.resources[sub.Resource] = r
		}
		e := &sharedEntry{owner: owner, sub: sub}
		r.all[e] = true
		s.owners[owner] = append(s.owners[owner], e)
		parts := anchors(sub.Where)
		for _, part := range parts {
			for _, v := range part.values {
				r.required[v.key(part.column)]++
			}
		}
		anchor := r.leastShared(parts)
		if anchor == nil {
			r.scan[e] = true
			continue
		}
		r.columns[anchor.column]++
		for _, v := range anchor.values {
			key := v.key(anchor.column)
			e.keys = append(e.keys, key)
			if r.lookup[key] == nil {
				r.lookup[key] = map[*sharedEntry]bool{}
			}
			r.lookup[key][e] = true
		}
	}
}

// leastShared is the part whose keys the fewest subscriptions require, so a
// change finds the fewest candidates by it: for example a page's channel
// rather than the workspace every page shares. The first such part wins a tie.
func (r *sharedResource) leastShared(parts []*Condition) *Condition {
	var best *Condition
	bestCount := 0
	for _, part := range parts {
		count := 0
		for _, v := range part.values {
			count += r.required[v.key(part.column)]
		}
		if best == nil || count < bestCount {
			best, bestCount = part, count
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
		for _, part := range anchors(e.sub.Where) {
			for _, v := range part.values {
				key := v.key(part.column)
				if r.required[key]--; r.required[key] == 0 {
					delete(r.required, key)
				}
			}
		}
		for i, key := range e.keys {
			if i == 0 {
				if r.columns[key.column]--; r.columns[key.column] == 0 {
					delete(r.columns, key.column)
				}
			}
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
		if eff, ok := effectOf(e.sub.membership(before), e.sub.membership(after)); ok {
			into = append(into, Owned{Owner: e.owner, Tag: Tag{ID: e.sub.ID, Effect: eff}})
		}
	}
	for e := range r.scan {
		test(e)
	}
	for column := range r.columns {
		r.lookupRow(column, before, test)
		r.lookupRow(column, after, test)
	}
	return sortOwned(into, start)
}

// lookupRow calls found with each subscription looked up by the row's value
// of column, as text and, when it reads as one, as a number.
func (r *sharedResource) lookupRow(column string, row *view, found func(*sharedEntry)) {
	if row == nil {
		return
	}
	v, ok := row.get(column)
	if !ok || v.Kind != change.Text {
		return
	}
	for e := range r.lookup[indexKey{column: column, text: v.Text}] {
		found(e)
	}
	if n, ok := parseNumber(v.Text); ok {
		for e := range r.lookup[indexKey{column: column, number: true, text: n.RatString()}] {
			found(e)
		}
	}
}

func sortOwned(tags []Owned, start int) []Owned {
	slices.SortFunc(tags[start:], func(a, b Owned) int { return cmp.Or(cmp.Compare(a.Owner, b.Owner), a.ID-b.ID) })
	return tags
}
