package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/event"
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
		NewRow: change.Row{"id": {Kind: change.Text, Text: "1"}, "body": {Kind: change.Text, Text: strings.Repeat("b", 200)}, "note": {Kind: change.Text, Text: strings.Repeat("<", 400)}, "room": room}}
	insert(f, 11, 110, long)
	// Each of a, b and c's entries is about 500 bytes: two fit in one event.
	// Wide's note holds 400 bytes that JSON escapes to 2,400, so its entry
	// alone fits in none, though only its encoding shows it.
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

func TestAnEntryThatFillsAnEventToItsBoundIsSent(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	insert(f, 11, 110)
	entries, _ := f.Since(100)
	item := Entry{ID: "r1", Cursor: entries[0].Cursor, Changes: []event.Change{{Resource: "messages"}}}
	raw, err := json.Marshal(item)
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(encodedEvent{Envelope: r.w.envelope(entries[0]), Data: encodedData{Registrations: []json.RawMessage{raw}}})
	if err != nil {
		t.Fatal(err)
	}
	r.w.maxEvent = len(full)
	if err := r.w.sendEntries(context.Background(), entries[0], []Entry{item}); err != nil {
		t.Fatal(err)
	}
	if len(r.sent) != 1 {
		t.Fatalf("sent %+v, want one event", r.sent)
	}
	if _, ok := r.sent[0].(Event); !ok {
		t.Fatalf("sent %+v, want the event", r.sent[0])
	}
}

func TestChangesSureToPassTheEventBoundEndTheQueryBeforeTheyAreEncoded(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.w.maxEvent = 1500
	r.post(register("thin", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("wide", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"}}))
	expect(t, r.step())
	// Each row alone fits; the three together do not.
	var rows []change.Change
	for i := range 3 {
		id := change.Value{Kind: change.Text, Text: fmt.Sprint("w", i)}
		rows = append(rows, change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
			Key: change.Row{"id": id}, NewRow: change.Row{"id": id, "room": room, "body": {Kind: change.Text, Text: strings.Repeat("b", 600)}}})
	}
	insert(f, 11, 110, rows...)
	entries, _ := f.Since(100)
	items, over := r.w.items(entries[0], r.w.sortedIDs())
	if len(items) != 1 || items[0].ID != "thin" || len(over) != 1 || over[0] != "wide" {
		t.Fatalf("items %+v, over %v: want thin's entry, and wide over", items, over)
	}
}
