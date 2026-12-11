package relay

import (
	"testing"
	"time"
)

func TestALiveQueryTheServiceGetsToTooLateEndsWithGap(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	clock := time.Now()
	r.w.now = func() time.Time { return clock }
	r.post(register("early", map[string]any{"cursor": seal(f, 100)}))
	expect(t, r.step())
	insert(f, 11, 110)
	// The worker gets to transaction 11 only past the default lag of ten seconds.
	clock = clock.Add(11 * time.Second)
	// One placed since has the whole lag from when it was placed.
	r.post(register("late", map[string]any{"cursor": seal(f, 100)}))
	expect(t, r.step(), "gap early", "late:11")
	if _, ok := r.w.regs["early"]; ok {
		t.Fatal("the query that lagged is still registered")
	}
}
