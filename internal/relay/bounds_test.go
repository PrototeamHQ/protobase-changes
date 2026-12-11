package relay

import (
	"strconv"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

func intPtr(n int) *int { return &n }

// messageRow is an insert of messages row id.
func messageRow(id int) change.Change {
	text := strconv.Itoa(id)
	return change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
		Key: change.Row{"id": {Kind: change.Text, Text: text}}, NewRow: change.Row{"id": {Kind: change.Text, Text: text}, "room": room}}
}

func TestATransactionOfMoreRowsThanTheBoundEndsTheQueryWithGap(t *testing.T) {
	f := newFeed(t, 10)
	f.App.Live.TransactionRows = intPtr(2)
	r := newRelay(t, f)
	r.post(register("all", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("one", map[string]any{"cursor": seal(f, 100),
		"subs": []map[string]any{{"resource": "messages", "where": map[string]any{"eq": []any{"id", 11}}}}}))
	expect(t, r.step())
	insert(f, 11, 110, messageRow(1), messageRow(2))
	expect(t, r.step(), "gap all", "one:11")
	if _, ok := r.w.regs["all"]; ok {
		t.Fatal("the query over the bound is still registered")
	}
	// Two rows are within the bound.
	r.post(register("all", map[string]any{"cursor": seal(f, 110)}))
	insert(f, 12, 120, messageRow(3))
	expect(t, r.step(), "all:12", "all:3")
}

func TestATransactionPastItsTestsEndsTheQueriesOfTheTablesItGoesOnChanging(t *testing.T) {
	f := newFeed(t, 10)
	// Each row tests both registrations of messages: past four tests, the third row is not matched.
	f.App.Live.TransactionTests = intPtr(4)
	r := newRelay(t, f)
	r.post(register("a", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("b", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("orders", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{{"resource": "orders", "where": inRoom}}}))
	expect(t, r.step())
	order := change.Change{Table: change.Table{Schema: "public", Name: "orders"}, Operation: change.Insert,
		Key: change.Row{"id": {Kind: change.Text, Text: "o1"}}, NewRow: change.Row{"id": {Kind: change.Text, Text: "o1"}, "room": room}}
	insert(f, 11, 110, order, messageRow(1), messageRow(2))
	// orders was matched before the tests ran out, and the rest changes only messages.
	expect(t, r.step(), "gap a", "gap b", "orders:o1")
	if r.w.index.Tests() > 6 {
		t.Fatalf("tested %d subscriptions, want matching to stop", r.w.index.Tests())
	}
}
