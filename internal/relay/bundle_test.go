package relay

import (
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/event"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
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
	tagged := func(tag match.Tag) event.Change { return event.Change{Subscriptions: []match.Tag{tag}} }
	cases := []struct{ earlier, later, want match.Tag }{{enter, update, enter}, {leave, enter, update}, {update, leave, leave}, {enter, leave, leave}}
	for _, c := range cases {
		got := merged(tagged(c.earlier), tagged(c.later))
		if got.Subscriptions[0] != c.want {
			t.Errorf("%s then %s: %s, want %s", c.earlier.Effect, c.later.Effect, got.Subscriptions[0].Effect, c.want.Effect)
		}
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
