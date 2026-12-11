package relay

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/event"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

// maxEvery bounds a sub's every, in milliseconds: a minute.
const maxEvery = 60000

// bundle holds a registration's changes between its sends when its live
// query asks to hear at most once per interval, as a sidebar that shows
// which conversations have news needs no more. The first change after a
// quiet interval goes at once, and what follows goes together at the next
// tick at least an interval after that send: the latest change of each row,
// in the order the rows first changed. Ticks fall on whole intervals of the
// clock, so every bundle of one interval goes at once, in one event, rather
// than each on a timer of its own. A row is named by the key columns its
// sub lists; a change of a row without them is held as it is.
type bundle struct {
	every time.Duration
	// keys are the columns that name a row, by resource.
	keys map[string][]string
	// next is when it may send again.
	next time.Time
	held []event.Change
	// at is where each named row's change is in held.
	at map[string]int
	// last is the latest entry a held change came in, whose cursor the send
	// carries.
	last *feed.Entry
}

// newBundle is the bundle of a registration whose subs ask for one, the
// longest interval of them; nil when none does.
func newBundle(subs []token.Sub) *bundle {
	every := 0
	keys := map[string][]string{}
	for _, sub := range subs {
		every = max(every, sub.Every)
		if len(sub.Key) > 0 {
			keys[sub.Resource] = sub.Key
		}
	}
	if every == 0 {
		return nil
	}
	return &bundle{every: time.Duration(every) * time.Millisecond, keys: keys, at: map[string]int{}}
}

// rowChange is a change for a registration with the row it changed, named by
// its key columns; empty when they are unknown.
type rowChange struct {
	change event.Change
	row    string
}

// columns are the key columns of resource as one text, by which bundles
// that name its rows alike share a row's name.
func (b *bundle) columns(resource string) string {
	return strings.Join(b.keys[resource], "\x00")
}

// row names the row of c by the resource's key columns, as the row after
// the change states them, or before it for a delete; empty when one lacks.
func (b *bundle) row(resource string, c *change.Change) string {
	columns := b.keys[resource]
	if len(columns) == 0 {
		return ""
	}
	row := c.NewRow
	if row == nil {
		row = c.OldRow
	}
	parts := []string{resource}
	for _, column := range columns {
		v, ok := row[column]
		if !ok || v.Kind != change.Text {
			return ""
		}
		parts = append(parts, v.Text)
	}
	name, err := json.Marshal(parts)
	if err != nil {
		panic("relay: a list of strings always encodes")
	}
	return string(name)
}

// take answers the changes of entry to send now: all of them when nothing is
// held and the interval since the last send has passed. Otherwise it holds
// them for flush and answers none.
func (b *bundle) take(entry *feed.Entry, changes []rowChange, now time.Time) []event.Change {
	if len(b.held) == 0 && !now.Before(b.next) {
		b.next = tickAfter(now, b.every)
		out := make([]event.Change, len(changes))
		for i, c := range changes {
			out[i] = c.change
		}
		return out
	}
	for _, c := range changes {
		b.hold(c)
	}
	b.last = entry
	return nil
}

func (b *bundle) hold(c rowChange) {
	if c.row == "" {
		b.held = append(b.held, c.change)
		return
	}
	if i, ok := b.at[c.row]; ok {
		b.held[i] = merged(b.held[i], c.change)
		return
	}
	b.at[c.row] = len(b.held)
	b.held = append(b.held, c.change)
}

// merged is what an earlier and a later change of one row did together: the
// later one, but a row that entered a subscription and then changed entered
// it, and one that left it and came back changed in it.
func merged(earlier, later event.Change) event.Change {
	for i := range later.Subscriptions {
		tag := &later.Subscriptions[i]
		for _, was := range earlier.Subscriptions {
			switch {
			case was.ID != tag.ID:
			case was.Effect == match.Enter && tag.Effect == match.Update:
				tag.Effect = match.Enter
			case was.Effect == match.Leave && tag.Effect == match.Enter:
				tag.Effect = match.Update
			}
		}
	}
	return later
}

// due is when the held changes go; ok is false when none are held.
func (b *bundle) due() (at time.Time, ok bool) {
	return b.next, len(b.held) > 0
}

// flush takes the held changes once their time came, with the latest entry
// they came in; nil before then or when none are held.
func (b *bundle) flush(now time.Time) ([]event.Change, *feed.Entry) {
	if len(b.held) == 0 || now.Before(b.next) {
		return nil, nil
	}
	held, last := b.held, b.last
	b.held, b.at, b.last = nil, map[string]int{}, nil
	// The tick after the one that was due, so a flush a moment late does not
	// skip a tick; a tick long past starts from now.
	b.next = b.next.Add(b.every)
	if !b.next.After(now) {
		b.next = tickAfter(now, b.every)
	}
	return held, last
}

// tickAfter is the first whole interval of the clock at least every after now.
func tickAfter(now time.Time, every time.Duration) time.Time {
	earliest := now.Add(every)
	tick := earliest.Truncate(every)
	if tick.Before(earliest) {
		tick = tick.Add(every)
	}
	return tick
}
