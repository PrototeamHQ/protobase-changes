package supervise

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// counted is a run that fails at once, counting its calls and failures.
type counted struct {
	calls, failures int
	starts          []time.Time
}

func (c *counted) run(context.Context) error {
	c.calls++
	c.starts = append(c.starts, time.Now())
	return errors.New("the database is gone")
}

func (c *counted) failed(error) { c.failures++ }

func TestAGroupStartsAsleepAndRunsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c counted
		g := NewGroup(Backoff{First: time.Second, Max: time.Minute})
		g.Add(c.run, c.failed)
		time.Sleep(time.Hour)
		if g.Awake() || c.calls != 0 || c.failures != 0 {
			t.Fatalf("awake %v with %d calls and %d failures, want asleep with none", g.Awake(), c.calls, c.failures)
		}
	})
}

func TestSleepEndsEveryRunAndReportsNoFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGroup(Backoff{First: time.Second, Max: time.Minute})
		var ended, failures atomic.Int32
		for range 2 {
			g.Add(func(ctx context.Context) error {
				<-ctx.Done()
				ended.Add(1)
				return errors.New("the connection closed")
			}, func(error) { failures.Add(1) })
		}
		g.Wake(context.Background())
		synctest.Wait()
		g.Sleep()
		if g.Awake() || ended.Load() != 2 || failures.Load() != 0 {
			t.Fatalf("awake %v with %d runs ended and %d failures, want asleep, 2 and 0", g.Awake(), ended.Load(), failures.Load())
		}
	})
}

func TestNothingRunsWhileAsleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c counted
		g := NewGroup(Backoff{First: time.Second, Max: time.Minute})
		g.Add(c.run, c.failed)
		g.Wake(context.Background())
		synctest.Wait()
		g.Sleep()
		calls, failures := c.calls, c.failures
		time.Sleep(time.Hour)
		if c.calls != calls || c.failures != failures {
			t.Fatalf("%d calls and %d failures while asleep, want none", c.calls-calls, c.failures-failures)
		}
	})
}

func TestWakeRunsAtOnceWhateverTheLastWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c counted
		g := NewGroup(Backoff{First: time.Second, Max: time.Minute})
		g.Add(c.run, c.failed)
		g.Wake(context.Background())
		// Long enough to reach the longest wait between failures.
		time.Sleep(3 * time.Minute)
		g.Sleep()
		slept := time.Now()
		g.Wake(context.Background())
		synctest.Wait()
		defer g.Sleep()
		last := c.starts[len(c.starts)-1]
		if !last.Equal(slept) {
			t.Fatalf("the run started %v after the wake, want at once", last.Sub(slept))
		}
	})
}

func TestWakeAndSleepTwiceChangeNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewGroup(Backoff{First: time.Second, Max: time.Minute})
		running := 0
		g.Add(func(ctx context.Context) error {
			running++
			<-ctx.Done()
			running--
			return ctx.Err()
		}, func(error) {})
		g.Wake(context.Background())
		g.Wake(context.Background())
		synctest.Wait()
		if running != 1 {
			t.Fatalf("%d runs after two wakes, want 1", running)
		}
		g.Sleep()
		g.Sleep()
		if running != 0 || g.Awake() {
			t.Fatalf("%d runs after two sleeps, want none", running)
		}
	})
}
