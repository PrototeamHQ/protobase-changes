package relay

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/event"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

// edit is an update of message id that keeps its key, with body.
func edit(id, body string) change.Change {
	return change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Update,
		Key:    change.Row{"id": {Kind: change.Text, Text: id}},
		NewRow: change.Row{"id": {Kind: change.Text, Text: id}, "body": {Kind: change.Text, Text: body}, "room": room}}
}

func bundled(every int, key ...string) []map[string]any {
	sub := map[string]any{"resource": "messages", "where": inRoom, "every": every}
	if len(key) > 0 {
		sub["key"] = key
	}
	return []map[string]any{sub}
}

func TestABundledQueryHearsAtMostOncePerInterval(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	now := time.Unix(1000, 250_000_000)
	r.w.now = func() time.Time { return now }
	r.post(register("r1", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"}, "subs": bundled(1000, "id")}))
	expect(t, r.step())

	// The first change after a quiet interval goes at once.
	insert(f, 11, 110)
	expect(t, r.step(), "r1:11")
	// What follows within the interval waits, the latest change of each row.
	insert(f, 12, 120, edit("11", "first"))
	insert(f, 13, 130, edit("11", "second"))
	expect(t, r.step())
	// The first whole second at least a second after the send.
	if at, ok := r.w.nextFlush(); !ok || !at.Equal(time.Unix(1002, 0)) {
		t.Fatalf("next flush %v %v", at, ok)
	}
	now = time.Unix(1001, 900_000_000)
	expect(t, r.step())
	now = time.Unix(1002, 0)
	sent := r.step()
	expect(t, sent, "r1:12", "r1:11", "r1:13")
	entry := sent[0].(Event).Data.Registrations[0]
	if held, _ := f.Since(120); entry.Cursor != held[0].Cursor {
		t.Fatalf("cursor %s, want the latest transaction's", entry.Cursor)
	}
	if c := entry.Changes[1]; c.NewRow["body"] != "second" || c.Subscriptions[0].Effect != match.Update {
		t.Fatalf("held change %+v, want the latest", c)
	}

	// A flush a moment after its tick holds what follows until the next tick, not the one after.
	insert(f, 14, 140)
	expect(t, r.step())
	now = time.Unix(1003, 10_000_000)
	expect(t, r.step(), "r1:14")
	insert(f, 15, 150)
	expect(t, r.step())
	if at, _ := r.w.nextFlush(); !at.Equal(time.Unix(1004, 0)) {
		t.Fatalf("next flush %v, want the next tick", at)
	}
}

func TestABundleSendsARowChangedPastAnEventsBoundOnceItMerged(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.w.maxEvent = 4 << 10
	now := time.Unix(1000, 0)
	r.w.now = func() time.Time { return now }
	r.post(register("r1", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"}, "subs": bundled(1000, "id")}))
	expect(t, r.step())
	insert(f, 11, 110)
	expect(t, r.step(), "r1:11")
	// Ten edits of a kilobyte each pass the bound together, and merge into one.
	var edits []change.Change
	for i := range 10 {
		edits = append(edits, edit("11", fmt.Sprint(i, strings.Repeat("x", 1<<10))))
	}
	insert(f, 12, 120, edits...)
	expect(t, r.step())
	now = time.Unix(1002, 0)
	expect(t, r.step(), "r1:12", "r1:11")
}

func TestBundlesOfOneIntervalGoTogetherAndRowsWithoutAKeyAreHeldAsTheyCame(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	now := time.Unix(1000, 0)
	r.w.now = func() time.Time { return now }
	r.post(register("keyed", map[string]any{"cursor": seal(f, 100), "subs": bundled(1000, "id")}))
	r.post(register("unkeyed", map[string]any{"cursor": seal(f, 100), "subs": bundled(1000)}))
	expect(t, r.step())
	insert(f, 11, 110)
	expect(t, r.step(), "keyed:11", "unkeyed:11")
	now = time.Unix(1000, 500_000_000)
	insert(f, 12, 120, edit("11", "a"), edit("11", "b"))
	expect(t, r.step())
	now = time.Unix(1001, 0)
	sent := r.step()
	expect(t, sent, "keyed:12", "keyed:11", "unkeyed:12", "unkeyed:11", "unkeyed:11")
	if len(sent) != 1 {
		t.Fatalf("sent %d events, want one for both bundles", len(sent))
	}
}

func TestBundlesMergeWhatARowDid(t *testing.T) {
	enter, update, leave := match.Tag{Effect: match.Enter}, match.Tag{Effect: match.Update}, match.Tag{Effect: match.Leave}
	tagged := func(tag match.Tag) event.Change {
		return event.Change{Subscriptions: []match.Tag{tag}, OldRow: map[string]any{"body": "old"}}
	}
	cases := []struct{ earlier, later, want match.Tag }{{enter, update, enter}, {leave, enter, update}, {update, leave, leave}, {enter, leave, leave}}
	for _, c := range cases {
		got := merged(tagged(c.earlier), tagged(c.later))
		if got.Subscriptions[0] != c.want {
			t.Errorf("%s then %s: %s, want %s", c.earlier.Effect, c.later.Effect, got.Subscriptions[0].Effect, c.want.Effect)
		}
		// An enter shows no old row.
		if (got.OldRow == nil) != (c.want == enter) {
			t.Errorf("%s then %s: old row %v", c.earlier.Effect, c.later.Effect, got.OldRow)
		}
	}
}

func TestBundlesKeepALargeValueAnUpdateLeftUnchanged(t *testing.T) {
	tags := []match.Tag{{Effect: match.Update}}
	earlier := event.Change{Operation: change.Update, Subscriptions: tags, NewRow: map[string]any{"body": "long", "title": "a", "note": "x"}}
	// The later update left body unchanged and set note to null.
	later := event.Change{Operation: change.Update, Subscriptions: slices.Clone(tags), NewRow: map[string]any{"title": "b", "note": nil}}
	got := merged(earlier, later)
	if fmt.Sprint(got.NewRow) != "map[body:long note:<nil> title:b]" {
		t.Fatalf("merged new row %v", got.NewRow)
	}
	if len(later.NewRow) != 2 {
		t.Fatalf("merging changed the later row %v, which other registrations share", later.NewRow)
	}
	deleted := merged(earlier, event.Change{Operation: change.Delete, Subscriptions: []match.Tag{{Effect: match.Leave}}})
	if deleted.NewRow != nil {
		t.Fatalf("a delete got the new row %v", deleted.NewRow)
	}
}

// held holds the changes cs of messages in a bundle keyed by id, each in the
// subscriptions tags, and answers what it holds by body or operation.
func held(tags []match.Tag, cs ...change.Change) []string {
	b := newBundle([]token.Sub{{Resource: "messages", Every: 1000, Key: []string{"id"}}})
	for i := range cs {
		c := event.Change{Resource: "messages", Operation: cs[i].Operation, Subscriptions: slices.Clone(tags)}
		if body, ok := cs[i].NewRow["body"]; ok {
			c.NewRow = map[string]any{"body": body.Text}
		}
		b.hold(rowChange{change: c, row: b.row("messages", &cs[i])})
	}
	var out []string
	for _, c := range b.held {
		if c.NewRow == nil {
			out = append(out, string(c.Operation))
			continue
		}
		out = append(out, c.NewRow["body"].(string))
	}
	return out
}

func TestBundlesKeepInOrderWhatATruncateOrAChangedKeyDid(t *testing.T) {
	tags := []match.Tag{{Effect: match.Update}}
	// Message 1 becomes message 2.
	moved := edit("2", "moved")
	moved.Key = change.Row{"id": {Kind: change.Text, Text: "1"}}
	moved.OldRowKind, moved.OldRow = change.OldKeyOnly, moved.Key
	truncate := change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Truncate}
	got := held(tags, edit("1", "a"), moved, edit("2", "b"), edit("2", "c"), truncate, edit("2", "d"), edit("1", "e"))
	if fmt.Sprint(got) != "[a moved c truncate d e]" {
		t.Fatalf("held %v", got)
	}
}

func TestBundlesKeepApartARowsChangesOfOtherSubscriptions(t *testing.T) {
	b := newBundle([]token.Sub{{Resource: "messages", Every: 1000, Key: []string{"id"}}})
	c := edit("1", "a")
	row := b.row("messages", &c)
	// The row moves from subscription 0 to 1, then leaves 1 too.
	b.hold(rowChange{change: event.Change{Resource: "messages",
		Subscriptions: []match.Tag{{ID: 0, Effect: match.Leave}, {ID: 1, Effect: match.Enter}}}, row: row})
	b.hold(rowChange{change: event.Change{Resource: "messages",
		Subscriptions: []match.Tag{{ID: 1, Effect: match.Leave}}}, row: row})
	b.hold(rowChange{change: event.Change{Resource: "messages",
		Subscriptions: []match.Tag{{ID: 1, Effect: match.Enter}}}, row: row})
	if len(b.held) != 2 || b.held[0].Subscriptions[0].Effect != match.Leave || b.held[1].Subscriptions[0].Effect != match.Update {
		t.Fatalf("held %+v, want the move and then the row changed in 1", b.held)
	}
}

func TestRefusedBundles(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	for name, subs := range map[string][]map[string]any{
		"negative every": bundled(-1),
		"every too long": bundled(60001),
		"empty key":      bundled(1000, "id", ""),
	} {
		r.post(register("x", map[string]any{"cursor": seal(f, 100), "subs": subs}))
		if sent := r.step(); len(sent) != 1 || sent[0].(Notice).Type != RefusedType {
			t.Errorf("%s: sent %+v, want refused", name, sent)
		}
	}
}
