package destination

import (
	"context"
	"sync"
)

// gate lets puts reach the store only while the app's database is awake:
// falling asleep turns new puts away and ends those under way, then waits
// for them, so a put stuck in the store holds no sleep back.
type gate struct {
	mu       sync.Mutex
	sleeping bool
	// awake ends when the database falls asleep, ending the puts under way.
	awake context.Context
	sleep context.CancelFunc
	puts  sync.WaitGroup
}

func newGate() *gate {
	g := &gate{}
	g.awake, g.sleep = context.WithCancel(context.Background())
	return g
}

// enter starts a put, or returns ErrSleeping while the database sleeps. The
// ctx it returns ends, with ErrSleeping as its cause, once the database
// falls asleep; call done when the put is over.
func (g *gate) enter(ctx context.Context) (context.Context, func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sleeping {
		return nil, nil, ErrSleeping
	}
	g.puts.Add(1)
	ctx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(g.awake, func() { cancel(ErrSleeping) })
	return ctx, func() {
		stop()
		cancel(nil)
		g.puts.Done()
	}, nil
}

func (g *gate) asleep() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sleeping
}

// set sets whether the database sleeps. Once it returns asleep, no put is
// under way.
func (g *gate) set(sleeping bool) {
	g.mu.Lock()
	if sleeping == g.sleeping {
		g.mu.Unlock()
		return
	}
	g.sleeping = sleeping
	if !sleeping {
		g.awake, g.sleep = context.WithCancel(context.Background())
		g.mu.Unlock()
		return
	}
	g.sleep()
	g.mu.Unlock()
	g.puts.Wait()
}
