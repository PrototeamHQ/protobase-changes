package relay

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/event"
)

func expect(t *testing.T, sent []any, want ...string) {
	t.Helper()
	if got := summary(sent); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("sent %v, want %v", got, want)
	}
}

func TestRegisterFromASnapshotGetsWhatItDidNotSee(t *testing.T) {
	f := newFeed(t, 10)
	// 11 committed before the snapshot, 12 was in progress at it and 13 began after it.
	insert(f, 11, 110)
	insert(f, 12, 120)
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"snapshot": "12:13:12", "fields": []string{"body"}}))
	sent := r.step()
	expect(t, sent, "r1:12")

	e := sent[0].(Event)
	if e.Type != event.TransactionType || e.App != "shop" || e.Source != "https://shop.example" || e.SpecVersion != "1.0" {
		t.Fatalf("event %+v", e)
	}
	entry := e.Data.Registrations[0]
	if held, _ := f.Since(110); entry.Cursor != held[0].Cursor || e.ID != held[0].ID {
		t.Fatalf("entry %+v, want the transaction's cursor", entry)
	}
	if c := entry.Changes[0]; c.NewRow["body"] != "b12" || c.NewRow["id"] != nil || c.Subscriptions[0].ID != 0 {
		t.Fatalf("change %+v, want the body field alone", c)
	}
	insert(f, 13, 130)
	expect(t, r.step(), "r1:13")
}

func TestRegisterFromACursorResumesAfterIt(t *testing.T) {
	f := newFeed(t, 10)
	insert(f, 11, 110)
	insert(f, 12, 120)
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"cursor": seal(f, 110)}))
	sent := r.step()
	expect(t, sent, "r1:12")
	if c := sent[0].(Event).Data.Registrations[0].Changes[0]; c.NewRow != nil {
		t.Fatalf("change %+v, want no row without fields", c)
	}
}

func TestAStartTheTailNoLongerHoldsGetsGap(t *testing.T) {
	f := newFeed(t, 2)
	for i := range 3 {
		insert(f, uint32(11+i), pglogrepl.LSN(110+10*i))
	}
	r := newRelay(t, f)
	r.post(register("cursor", map[string]any{"cursor": seal(f, 100)}))
	// The snapshot missed transaction 11, which the tail dropped.
	r.post(register("snapshot", map[string]any{"snapshot": "11:12:11"}))
	// This one saw 11 and gets the rest.
	r.post(register("seen", map[string]any{"snapshot": "12:13:12"}))
	expect(t, r.step(), "gap cursor", "gap snapshot", "seen:12", "seen:13")
}

func TestFallingBehindTheTailGetsGap(t *testing.T) {
	f := newFeed(t, 2)
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("r2", map[string]any{"cursor": seal(f, 100)}))
	insert(f, 11, 110)
	expect(t, r.step(), "r1:11", "r2:11")
	r.post(map[string]any{"type": "unregister", "app": "shop", "id": "r1"})
	for i := range 2 {
		insert(f, uint32(12+i), pglogrepl.LSN(120+10*i))
	}
	expect(t, r.step(), "r2:12", "r2:13")
	r.post(register("r3", map[string]any{"cursor": seal(f, 110)}))
	expect(t, r.step(), "r3:12", "r3:13")
	for i := range 3 {
		insert(f, uint32(14+i), pglogrepl.LSN(140+10*i))
	}
	expect(t, r.step(), "gap r2", "gap r3")
}

func TestRevocationEndsTheRegistration(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("visitor", map[string]any{"cursor": seal(f, 100), "sid": "", "anonymous": true}))
	insert(f, 11, 110)
	expect(t, r.step(), "r1:11", "visitor:11")
	// The transaction that revoked it goes only to the others.
	insert(f, 12, 120, revocation("s9"))
	expect(t, r.step(), "revoked r1", "visitor:12")
	// A register for a revoked session ends at once.
	r.post(register("r2", map[string]any{"cursor": seal(f, 120)}))
	expect(t, r.step(), "revoked r2")
}

func TestARevokedAccessEndsEveryRegistrationGrantedUnderIt(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	from := map[string]any{"cursor": seal(f, 100)}
	with := func(more map[string]any) map[string]any {
		out := map[string]any{"cursor": seal(f, 100)}
		for k, v := range more {
			out[k] = v
		}
		return out
	}
	r.post(register("person", with(map[string]any{"access": "rules-1"})))
	r.post(register("visitor", with(map[string]any{"sid": "", "anonymous": true, "access": "rules-1"})))
	r.post(register("other", with(map[string]any{"access": "rules-2"})))
	r.post(register("none", from))
	insert(f, 11, 110)
	expect(t, r.step(), "none:11", "other:11", "person:11", "visitor:11")
	// Signed in or not, both granted under rules-1 end; the session lives on.
	insert(f, 12, 120, revocation(AccessPrefix+"rules-1"))
	expect(t, r.step(), "revoked person", "revoked visitor", "none:12", "other:12")
	// A register granted under the revoked access ends at once.
	r.post(register("late", map[string]any{"cursor": seal(f, 120), "sid": "", "anonymous": true, "access": "rules-1"}))
	r.post(register("fresh", map[string]any{"cursor": seal(f, 120), "access": "rules-3"}))
	insert(f, 13, 130)
	expect(t, r.step(), "revoked late", "fresh:13", "none:13", "other:13")
	// The session's own revocation still ends one that names an access.
	insert(f, 14, 140, revocation("s9"))
	expect(t, r.step(), "revoked fresh", "revoked none", "revoked other")
}

func TestARegisterWithAnEmptyAccessIsRefused(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"cursor": seal(f, 100), "access": ""}))
	sent := r.step()
	expect(t, sent, "refused r1")
	if reason := sent[0].(Notice).Reason; reason != "access is empty" {
		t.Fatalf("refused because %q", reason)
	}
}

func TestUnregisterStopsItsChanges(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"cursor": seal(f, 100)}))
	r.post(register("r2", map[string]any{"cursor": seal(f, 100)}))
	r.post(map[string]any{"type": "unregister", "app": "shop", "id": "r1"})
	insert(f, 11, 110)
	expect(t, r.step(), "r2:11")
	// Its id can be registered again.
	r.post(register("r1", map[string]any{"cursor": seal(f, 110)}))
	insert(f, 12, 120)
	expect(t, r.step(), "r1:12", "r2:12")
}

func TestRegistersWaitForTheFeed(t *testing.T) {
	f := newFeed(t, 10)
	f.Lost()
	r := newRelay(t, f)
	r.post(register("r1", map[string]any{"cursor": seal(f, 100)}))
	expect(t, r.step())
	if _, err := f.Resume(epoch, 100, 100); err != nil {
		t.Fatal(err)
	}
	insert(f, 11, 110)
	expect(t, r.step(), "r1:11")
}

func TestARegisterFromASnapshotOutlastsTheDropOfWhatItSaw(t *testing.T) {
	f := newFeed(t, 10)
	for xid := uint32(11); xid <= 20; xid++ {
		insert(f, xid, pglogrepl.LSN(10*xid))
	}
	r := newRelay(t, f)
	r.post(register("x", map[string]any{"snapshot": "21:21:"}))
	ctx := context.Background()
	if err := r.w.receive(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.w.place(ctx); err != nil {
		t.Fatal(err)
	}
	// A transaction comes in before the registration first reads, and the
	// full tail drops its oldest, which the snapshot saw.
	insert(f, 21, 210)
	if err := r.w.deliver(ctx); err != nil {
		t.Fatal(err)
	}
	expect(t, r.sent, "x:21")
}

func TestRefusedRegisters(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.post(register("ok", map[string]any{"cursor": seal(f, 100)}))
	r.step()
	cases := map[string]map[string]any{
		"taken id":       register("ok", map[string]any{"cursor": seal(f, 100)}),
		"no subs":        register("x", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{}}),
		"bad conditions": register("x", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{{"resource": "messages", "where": map[string]any{"nope": 1}}}}),
		"no resource":    register("x", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{{"where": nil}}}),
		"sid and anon":   register("x", map[string]any{"cursor": seal(f, 100), "anonymous": true}),
		"no session":     register("x", map[string]any{"cursor": seal(f, 100), "sid": ""}),
		"both starts":    register("x", map[string]any{"cursor": seal(f, 100), "snapshot": "11:11:"}),
		"no start":       register("x", nil),
		"bad snapshot":   register("x", map[string]any{"snapshot": "11:10:"}),
		"bad cursor":     register("x", map[string]any{"cursor": "abc"}),
	}
	for name, m := range cases {
		r.post(m)
		sent := r.step()
		if n, ok := sent[0].(Notice); len(sent) != 1 || !ok || n.Type != RefusedType || n.ID != m["id"] || n.App != "shop" || n.Reason == "" {
			t.Errorf("%s: sent %+v, want refused", name, sent)
		}
	}
	insert(f, 11, 110)
	expect(t, r.step(), "ok:11")
}

func TestRegistrationsMatchedTogetherEachReadTheirOwnFieldsAndSides(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	where := func(id string) map[string]any { return map[string]any{"eq": []any{"id", id}} }
	r.post(register("body", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"},
		"subs": []map[string]any{{"resource": "messages", "where": where("11")}}}))
	r.post(register("both", map[string]any{"cursor": seal(f, 100), "fields": []string{"id", "body"},
		"subs": []map[string]any{{"resource": "messages", "where": where("11")}}}))
	// A field whose name joins both of those reads a column no table has.
	r.post(register("joined", map[string]any{"cursor": seal(f, 100), "fields": []string{"id\x00body"},
		"subs": []map[string]any{{"resource": "messages", "where": where("11")}}}))
	r.post(register("thin", map[string]any{"cursor": seal(f, 100),
		"subs": []map[string]any{{"resource": "messages", "where": where("11")}, {"resource": "messages", "where": where("12")}}}))
	expect(t, r.step())
	insert(f, 11, 110)
	sent := r.step()
	expect(t, sent, "body:11", "both:11", "joined:11", "thin:11")
	entries := sent[0].(Event).Data.Registrations
	if got := entries[0].Changes[0].NewRow; fmt.Sprint(got) != "map[body:b11]" {
		t.Errorf("body read %v", got)
	}
	if got := entries[1].Changes[0].NewRow; fmt.Sprint(got) != "map[body:b11 id:11]" {
		t.Errorf("both read %v", got)
	}
	if got := entries[2].Changes[0].NewRow; got != nil {
		t.Errorf("joined read %v", got)
	}
	if c := entries[3].Changes[0]; c.NewRow != nil || len(c.Subscriptions) != 1 || c.Subscriptions[0].ID != 0 {
		t.Errorf("thin read %+v", c)
	}
}

func TestALiveQueryWithNothingToLookItUpByIsRefused(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	cases := map[string][]map[string]any{
		"a range":         {{"resource": "messages", "where": map[string]any{"gt": []any{"id", 5}}}},
		"an or":           {{"resource": "messages", "where": map[string]any{"or": []any{inRoom, map[string]any{"eq": []any{"id", 1}}}}}},
		"one of its subs": {{"resource": "messages", "where": inRoom}, {"resource": "reactions", "where": map[string]any{"is_null": "deleted_at"}}},
	}
	for name, subs := range cases {
		r.post(register("x", map[string]any{"cursor": seal(f, 100), "subs": subs}))
		sent := r.step()
		resource := subs[len(subs)-1]["resource"].(string)
		if n, ok := sent[0].(Notice); len(sent) != 1 || !ok || n.Type != RefusedType || !strings.Contains(n.Reason, "live query of "+resource) {
			t.Errorf("%s: sent %+v, want refused naming %s", name, sent, resource)
		}
	}
}

func TestALiveQueryOfEveryRowIsServedWithinTheAppsBounds(t *testing.T) {
	f := newFeed(t, 10)
	f.App.Live.Queries = intPtr(2)
	r := newRelay(t, f)
	// One leaves its where out, and one gives it as null.
	r.post(register("left-out", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{{"resource": "messages"}}}))
	expect(t, r.step())
	r.post(register("null", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{{"resource": "messages", "where": nil}}}))
	expect(t, r.step())
	insert(f, 11, 110)
	expect(t, r.step(), "left-out:11", "null:11")

	// Each counts as one of the app's live queries, as any other does.
	r.post(register("more", map[string]any{"cursor": seal(f, 100), "subs": []map[string]any{{"resource": "messages"}}}))
	if sent := r.step(); !refusedFor(sent, "more", "live.queries") {
		t.Fatalf("sent %+v, want more refused", sent)
	}
}

func TestABusyWorkerRefusesRegistersAtOnceAndBoundsUnregisters(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	register := func(id string) Message {
		return Message{Type: RegisterType, App: "shop", ID: id}
	}
	// Registers of a kilobyte each: as many as fill the queue are queued.
	const size = 1 << 10
	for i := range maxQueuedBytes / size {
		if !r.w.post(register(fmt.Sprint("r", i)), size) {
			t.Fatalf("register %d of %d not queued", i, maxQueuedBytes/size)
		}
	}
	if r.w.post(register("one too many"), 1) {
		t.Fatal("a register past the queue was queued")
	}
	// Unregisters are queued in as many bytes again, and no more.
	unregister := Message{Type: UnregisterType, App: "shop", ID: "r0"}
	for i := range maxQueuedBytes / size {
		if !r.w.post(unregister, size) {
			t.Fatalf("unregister %d of %d not queued", i, maxQueuedBytes/size)
		}
	}
	if r.w.post(unregister, 1) {
		t.Fatal("an unregister past its room was queued")
	}
	// Once the worker applied them, registers are queued again.
	r.step()
	if !r.w.post(register("later"), size) {
		t.Fatal("a register after the queue emptied was not queued")
	}
}
