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
		NewRow: change.Row{"id": {Kind: change.Text, Text: id}, "body": {Kind: change.Text, Text: body}}}
}

func TestABundledQueryHearsAtMostOncePerInterval(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	now := time.Unix(1000, 250_000_000)
	r.w.now = func() time.Time { return now }
	r.post(register("r1", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"},
		"subs": []map[string]any{{"resource": "messages", "every": 1000, "key": []string{"id"}}}}))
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

func TestBundlesMergeWhatARowDid(t *testing.T) {
	enter, update, leave := match.Tag{Effect: match.Enter}, match.Tag{Effect: match.Update}, match.Tag{Effect: match.Leave}
	cases := []struct{ earlier, later, want match.Tag }{{enter, update, enter}, {leave, enter, update}, {update, leave, leave}, {enter, leave, leave}}
	for _, c := range cases {
		got := merged(changeTagged(c.earlier), changeTagged(c.later))
		if got.Subscriptions[0] != c.want {
			t.Errorf("%s then %s: %s, want %s", c.earlier.Effect, c.later.Effect, got.Subscriptions[0].Effect, c.want.Effect)
		}
	}
}

func TestATransactionOfMoreRowsThanTheBoundEndsTheQueryWithGap(t *testing.T) {
	f := newFeed(t, 10)
	f.App.LiveTransactionRows = 2
	r := newRelay(t, f)
	r.post(register("all", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("one", map[string]any{"cursor": seal(f, 100),
		"subs": []map[string]any{{"resource": "messages", "where": map[string]any{"eq": []any{"id", "11"}}}}}))
	expect(t, r.step())
	insert(f, 11, 110, edit("1", "a"), edit("2", "b"))
	expect(t, r.step(), "gap all", "one:11")
	if _, ok := r.w.regs["all"]; ok {
		t.Fatal("the query over the bound is still registered")
	}
}

func changeTagged(tag match.Tag) event.Change {
	return event.Change{Subscriptions: []match.Tag{tag}}
}

func TestARowThatConcernsMoreQueriesThanTheBoundEndsThemWithGap(t *testing.T) {
	f := newFeed(t, 10)
	f.App.LiveChangeQueries = 2
	r := newRelay(t, f)
	r.post(register("a", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("b", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("c", map[string]any{"cursor": seal(f, 100),
		"subs": []map[string]any{{"resource": "messages", "where": map[string]any{"eq": []any{"id", "12"}}}}}))
	expect(t, r.step())
	insert(f, 11, 110)
	expect(t, r.step(), "a:11", "b:11")
	insert(f, 12, 120)
	expect(t, r.step(), "gap a", "gap b", "gap c")
}
