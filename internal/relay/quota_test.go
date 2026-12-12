package relay

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pglogrepl"
)

// refusedFor reports whether sent is one refusal of id whose reason names bound.
func refusedFor(sent []any, id, bound string) bool {
	if len(sent) != 1 {
		return false
	}
	n, ok := sent[0].(Notice)
	return ok && n.Type == RefusedType && n.ID == id && strings.Contains(n.Reason, bound)
}

func TestALiveQueryOfMoreTermsThanItsBoundIsRefused(t *testing.T) {
	f := newFeed(t, 10)
	// The and, its eq and the three values of its in.
	f.App.Live.QueryTerms = intPtr(5)
	r := newRelay(t, f)
	where := map[string]any{"and": []any{inRoom, map[string]any{"in": []any{"id", []int{1, 2, 3}}}}}
	subs := []map[string]any{{"resource": "messages", "where": where}}
	r.post(register("fits", map[string]any{"cursor": seal(f, 100), "subs": subs}))
	expect(t, r.step())
	// A field counts one more.
	r.post(register("wide", map[string]any{"cursor": seal(f, 100), "subs": subs, "fields": []string{"body"}}))
	if sent := r.step(); !refusedFor(sent, "wide", "live.query_terms") {
		t.Fatalf("sent %+v, want wide refused", sent)
	}
}

func TestASubOfEveryRowCountsOneTerm(t *testing.T) {
	f := newFeed(t, 10)
	f.App.Live.QueryTerms = intPtr(2)
	f.App.Live.Terms = intPtr(3)
	r := newRelay(t, f)
	every := map[string]any{"resource": "messages"}
	registerSubs := func(id string, n int) {
		subs := make([]map[string]any, n)
		for i := range subs {
			subs[i] = every
		}
		r.post(register(id, map[string]any{"cursor": seal(f, 100), "subs": subs}))
	}
	registerSubs("two", 2)
	expect(t, r.step())
	registerSubs("three", 3)
	if sent := r.step(); !refusedFor(sent, "three", "live.query_terms") {
		t.Fatalf("sent %+v, want three refused", sent)
	}
	registerSubs("one", 1)
	expect(t, r.step())
	registerSubs("more", 1)
	if sent := r.step(); !refusedFor(sent, "more", "live.terms") {
		t.Fatalf("sent %+v, want more refused", sent)
	}
}

func TestTheAppsLiveQueriesCountOverItsConnectionsUntilTheyEnd(t *testing.T) {
	f := newFeed(t, 2)
	f.App.Live.Queries = intPtr(2)
	a, b := newRelay(t, f), newRelay(t, f)
	b.w.quota = a.w.quota
	a.post(register("a1", map[string]any{"cursor": seal(f, 100)}))
	b.post(register("b1", map[string]any{"cursor": seal(f, 100)}))
	expect(t, a.step())
	expect(t, b.step())
	b.post(register("b2", map[string]any{"cursor": seal(f, 100)}))
	if sent := b.step(); !refusedFor(sent, "b2", "live.queries") {
		t.Fatalf("sent %+v, want b2 refused on the other connection's count", sent)
	}

	// An unregister frees a place.
	a.post(map[string]any{"type": "unregister", "app": "shop", "id": "a1"})
	expect(t, a.step())
	b.post(register("b2", map[string]any{"cursor": seal(f, 100)}))
	expect(t, b.step())

	// So does a registration that ends with gap, or one that never starts.
	for i := range 3 {
		insert(f, uint32(11+i), pglogrepl.LSN(110+10*i))
	}
	expect(t, b.step(), "gap b1", "gap b2")
	a.post(register("a2", map[string]any{"cursor": seal(f, 100)}))
	expect(t, a.step(), "gap a2")

	// And the end of a connection frees every registration it held.
	b.post(register("b3", map[string]any{"cursor": seal(f, 120)}))
	b.post(register("b4", map[string]any{"cursor": seal(f, 120)}))
	expect(t, b.step(), "b3:13", "b4:13")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := b.w.run(ctx); err == nil {
		t.Fatal("the worker ran on after its connection ended")
	}
	a.post(register("a3", map[string]any{"cursor": seal(f, 120)}))
	a.post(register("a4", map[string]any{"cursor": seal(f, 120)}))
	expect(t, a.step(), "a3:13", "a4:13")
}

func TestTheAppsLiveQueriesTogetherHoldAtMostItsTerms(t *testing.T) {
	f := newFeed(t, 10)
	f.App.Live.Terms = intPtr(3)
	r := newRelay(t, f)
	r.post(register("two", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"}}))
	expect(t, r.step())
	r.post(register("also two", map[string]any{"cursor": seal(f, 100), "fields": []string{"body"}}))
	if sent := r.step(); !refusedFor(sent, "also two", "live.terms") {
		t.Fatalf("sent %+v, want it refused", sent)
	}
	r.post(register("one", map[string]any{"cursor": seal(f, 100)}))
	expect(t, r.step())
}
