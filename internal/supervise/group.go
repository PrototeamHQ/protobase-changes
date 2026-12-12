package supervise

import (
	"context"
	"sync"
)

// task is one run a Group keeps going, with where its failures go.
type task struct {
	run    func(context.Context) error
	failed func(error)
}

// Group keeps its runs going under Run while it is awake. Sleep ends every
// run and waits for it, which reports no failure, and Wake starts them
// again at once, with no wait from an earlier failure. Its methods are not
// safe for concurrent use.
type Group struct {
	backoff Backoff
	tasks   []task
	// cancel ends the runs of the current wake; nil while asleep.
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewGroup returns a group that waits b between the failures of each run.
// It starts asleep.
func NewGroup(b Backoff) *Group {
	return &Group{backoff: b}
}

// Add adds a run to the group, which starts with the next Wake.
func (g *Group) Add(run func(context.Context) error, failed func(error)) {
	g.tasks = append(g.tasks, task{run: run, failed: failed})
}

// Awake reports whether the group's runs go on.
func (g *Group) Awake() bool { return g.cancel != nil }

// Wake starts every run under ctx, each kept going by Run until Sleep or
// until ctx ends. A group already awake goes on as it is.
func (g *Group) Wake(ctx context.Context) {
	if g.Awake() {
		return
	}
	ctx, g.cancel = context.WithCancel(ctx)
	for _, t := range g.tasks {
		g.wg.Go(func() { Run(ctx, g.backoff, t.run, t.failed) })
	}
}

// Sleep ends every run and waits until each has returned. A run that ends
// this way is no failure, so nothing is reported. A group already asleep
// stays as it is.
func (g *Group) Sleep() {
	if !g.Awake() {
		return
	}
	g.cancel()
	g.cancel = nil
	g.wg.Wait()
}
