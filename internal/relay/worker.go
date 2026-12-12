package relay

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
)

// maxQueuedBytes bounds the registers a worker holds before it applies
// them, by the bytes the relay sent of them. Past it, a register is refused
// at once, so an app whose worker is busy, such as matching a large
// transaction, holds up none of the other apps the connection serves. It
// holds tens of thousands of a page's registers, as a relay that connects
// again sends all at once.
const maxQueuedBytes = 8 << 20

// Unregisters are queued past maxQueuedBytes, by as many bytes again, as a
// queue of registers may be followed by an unregister of each. An unregister
// past that closes the connection, which ends every registration, since
// dropping it would leave its registration in place.

// busyReason is why a register to a worker that holds maxQueuedBytes is refused.
const busyReason = "the app's earlier registers are still waiting to be applied: register again after a moment"

// send writes one message to the relay.
type send func(ctx context.Context, msg any) error

// worker serves one app's registrations on one connection, in the order
// the relay sent its messages.
type worker struct {
	app  string
	feed *feed.Feed
	// quota counts the app's live queries across connections: the worker's
	// registrations, waiting or placed, count until they end.
	quota *Quota
	send  send
	now   func() time.Time

	// mu guards queue and queuedBytes: post fills them, run empties them.
	mu          sync.Mutex
	queue       []Message
	queuedBytes int
	// wake tells run that post queued a message.
	wake chan struct{}
	// maxEvent bounds one event it sends, in bytes.
	maxEvent int

	// Only run touches these.
	regs map[string]*registration
	// index finds the subscriptions of every placed registration a change
	// concerns.
	index *match.Shared
	// ids are the placed registrations' ids in order, nil once one comes or
	// goes (sortedIDs).
	ids []string
	// hits is the index's answer for one change, kept to fill again.
	hits []match.Owned
	// waiting are the registrations to place once the feed is ready.
	waiting []*registration
}

func newWorker(app string, f *feed.Feed, q *Quota, s send, now func() time.Time) *worker {
	return &worker{app: app, feed: f, quota: q, send: s, now: now, wake: make(chan struct{}, 1), maxEvent: maxEventBytes,
		regs: map[string]*registration{}, index: match.NewShared()}
}

// post queues a message the relay sent in size bytes for run, in order, and
// reports whether it did. It never waits: a message that would take the
// queued messages past maxQueuedBytes is not queued, or for an unregister
// past twice that.
func (w *worker) post(m Message, size int) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	limit := maxQueuedBytes
	if m.Type == UnregisterType {
		limit *= 2
	}
	if w.queuedBytes+size > limit {
		return false
	}
	w.queuedBytes += size
	w.queue = append(w.queue, m)
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return true
}

// run takes the posted messages and sends the registrations their changes
// until ctx ends or a send fails. Its registrations then end, and no longer
// count toward the app's quota.
func (w *worker) run(ctx context.Context) error {
	defer func() {
		for _, r := range w.regs {
			w.quota.release(r.terms)
		}
		for _, r := range w.waiting {
			w.quota.release(r.terms)
		}
	}()
	// Reset for each wait while a bundle holds changes; a Reset drops a stale
	// tick, so the timer needs no draining.
	flushTimer := time.NewTimer(time.Hour)
	defer flushTimer.Stop()
	for {
		// Taken before reading, so an append in between still wakes the wait.
		changed := w.feed.Changed()
		if err := w.step(ctx); err != nil {
			return err
		}
		var ready <-chan struct{}
		if len(w.waiting) > 0 {
			ready = w.feed.Ready()
		}
		var flush <-chan time.Time
		if at, ok := w.nextFlush(); ok {
			flushTimer.Reset(at.Sub(w.now()))
			flush = flushTimer.C
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		case <-w.wake:
		case <-ready:
		case <-flush:
		}
	}
}

// step applies the posted messages, places the registrations it can and
// sends them what the feed holds for them.
func (w *worker) step(ctx context.Context) error {
	if err := w.receive(ctx); err != nil {
		return err
	}
	if err := w.place(ctx); err != nil {
		return err
	}
	return w.deliver(ctx)
}

// receive applies the posted messages in order.
func (w *worker) receive(ctx context.Context) error {
	w.mu.Lock()
	queue := w.queue
	w.queue, w.queuedBytes = nil, 0
	w.mu.Unlock()
	for _, m := range queue {
		if err := w.apply(ctx, m); err != nil {
			return err
		}
	}
	return nil
}

// apply takes one message: a register waits to be placed, or is refused.
func (w *worker) apply(ctx context.Context, m Message) error {
	if m.Type == UnregisterType {
		w.drop(m.ID)
		w.waiting = slices.DeleteFunc(w.waiting, func(r *registration) bool {
			if r.id != m.ID {
				return false
			}
			w.quota.release(r.terms)
			return true
		})
		return nil
	}
	if w.registered(m.ID) {
		return w.notice(ctx, RefusedType, m.ID, "the id is registered already")
	}
	r, reason := newRegistration(m)
	if r == nil {
		return w.notice(ctx, RefusedType, m.ID, reason)
	}
	if reason := w.quota.take(r.terms); reason != "" {
		return w.notice(ctx, RefusedType, m.ID, reason)
	}
	w.waiting = append(w.waiting, r)
	return nil
}

// drop ends the placed registration of id, if there is one.
func (w *worker) drop(id string) {
	r, ok := w.regs[id]
	if !ok {
		return
	}
	w.quota.release(r.terms)
	delete(w.regs, id)
	w.index.Remove(id)
	w.ids = nil
}

func (w *worker) registered(id string) bool {
	_, ok := w.regs[id]
	return ok || slices.ContainsFunc(w.waiting, func(r *registration) bool { return r.id == id })
}

// place starts the waiting registrations, in the order they came, while
// the feed is ready. One that cannot start ends with a notice.
func (w *worker) place(ctx context.Context) error {
	for len(w.waiting) > 0 {
		r := w.waiting[0]
		result := r.place(w.feed, w.now())
		if result == notReady {
			return nil
		}
		w.waiting = w.waiting[1:]
		if result == placed {
			w.regs[r.id] = r
			w.index.Add(r.id, r.subs)
			w.ids = nil
			continue
		}
		w.quota.release(r.terms)
		if err := w.notice(ctx, placeNotices[result].typ, r.id, placeNotices[result].reason); err != nil {
			return err
		}
	}
	return nil
}

// placeNotices are what the relay hears of a registration that cannot start.
var placeNotices = map[placement]struct{ typ, reason string }{
	gap:           {GapType, ""},
	revoked:       {RevokedType, ""},
	invalidCursor: {RefusedType, "invalid cursor"},
}

func (w *worker) notice(ctx context.Context, typ, id, reason string) error {
	return w.send(ctx, Notice{Type: typ, App: w.app, ID: id, Reason: reason})
}
