package relay

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

func TestEventsStayWithinTheirBoundAndAnEntryPastItEndsItsQuery(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	var sizes []int
	send := r.w.send
	r.w.send = func(ctx context.Context, msg any) error {
		data, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, len(data))
		return send(ctx, msg)
	}
	r.w.maxEvent = 1500
	for _, id := range []string{"a", "b", "c", "wide"} {
		fields := []string{"body"}
		if id == "wide" {
			fields = []string{"body", "note"}
		}
		r.post(register(id, map[string]any{"cursor": seal(f, 100), "fields": fields}))
	}
	expect(t, r.step())
	long := change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
		Key:    change.Row{"id": {Kind: change.Text, Text: "1"}},
		NewRow: change.Row{"id": {Kind: change.Text, Text: "1"}, "body": {Kind: change.Text, Text: strings.Repeat("b", 200)}, "note": {Kind: change.Text, Text: strings.Repeat("n", 1500)}, "room": room}}
	insert(f, 11, 110, long)
	// Each of a, b and c's entries is about 500 bytes: two fit in one event, and wide's alone fits in none.
	expect(t, r.step(), "a:11", "a:1", "b:11", "b:1", "gap wide", "c:11", "c:1")
	for _, size := range sizes {
		if size > r.w.maxEvent {
			t.Errorf("sent an event of %d bytes, past %d", size, r.w.maxEvent)
		}
	}
	if len(sizes) != 3 {
		t.Errorf("sent %d messages, want two events and a gap", len(sizes))
	}
}
