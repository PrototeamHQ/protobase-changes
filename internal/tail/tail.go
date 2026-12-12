// Package tail keeps the latest committed transactions of one app in memory.
package tail

import (
	"sync"

	"github.com/jackc/pglogrepl"
)

// Item is what a tail keeps: anything that committed at a WAL position, and
// takes about Size bytes of memory.
type Item interface {
	Commit() pglogrepl.LSN
	Size() int64
}

// Tail is a ring of the last items, appended in commit order, bounded by a
// count and by the bytes they take: it always keeps the newest one. It is
// safe for concurrent use.
type Tail[T Item] struct {
	mu   sync.Mutex
	ring []T
	// head is the oldest item's place in ring, and count how many it holds.
	head, count int
	// bytes is what the items take, and maxBytes the most they may.
	bytes, maxBytes int64
	// floor is the position from which the tail holds every item.
	floor   pglogrepl.LSN
	changed chan struct{}
}

func New[T Item](size int, maxBytes int64) *Tail[T] {
	if size < 1 {
		panic("tail size must be at least 1")
	}
	return &Tail[T]{ring: make([]T, size), maxBytes: maxBytes, changed: make(chan struct{})}
}

// Append adds an item, dropping the oldest ones while the tail holds more
// items or bytes than it may, and wakes every waiter on Changed. It returns
// the items it dropped, oldest first.
func (t *Tail[T]) Append(item T) (dropped []T) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.count == len(t.ring) {
		dropped = append(dropped, t.dropOldest())
	}
	t.ring[(t.head+t.count)%len(t.ring)] = item
	t.count++
	t.bytes += item.Size()
	for t.bytes > t.maxBytes && t.count > 1 {
		dropped = append(dropped, t.dropOldest())
	}
	close(t.changed)
	t.changed = make(chan struct{})
	return dropped
}

// dropOldest drops the oldest item and raises the floor to it. Called with mu held.
func (t *Tail[T]) dropOldest() T {
	var zero T
	oldest := t.ring[t.head]
	t.ring[t.head] = zero
	t.head = (t.head + 1) % len(t.ring)
	t.count--
	t.bytes -= oldest.Size()
	t.floor = max(t.floor, oldest.Commit())
	return oldest
}

// Raise moves the floor up to lsn: the tail holds nothing committed at or
// before it that was not appended, such as before the stream it is fed from starts.
func (t *Tail[T]) Raise(lsn pglogrepl.LSN) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.floor = max(t.floor, lsn)
}

// Reset drops every item and moves the floor up to lsn, waking every waiter
// on Changed, for a stream that starts again from a new place in the WAL.
func (t *Tail[T]) Reset(lsn pglogrepl.LSN) {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.ring)
	t.head, t.count, t.bytes = 0, 0, 0
	t.floor = max(t.floor, lsn)
	close(t.changed)
	t.changed = make(chan struct{})
}

// Wake wakes every waiter on Changed without an item, such as when the
// position the tail is read up to moves.
func (t *Tail[T]) Wake() {
	t.mu.Lock()
	defer t.mu.Unlock()
	close(t.changed)
	t.changed = make(chan struct{})
}

// Floor returns the position from which the tail holds every item: Since
// refuses only positions below it.
func (t *Tail[T]) Floor() pglogrepl.LSN {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.floor
}

// Changed returns a channel that closes on the next Append or Wake.
func (t *Tail[T]) Changed() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.changed
}

// Since returns the kept items that committed after lsn, oldest first.
// ok is false when lsn is below the floor, so the tail may lack some of them.
func (t *Tail[T]) Since(lsn pglogrepl.LSN) (items []T, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if lsn < t.floor {
		return nil, false
	}
	kept := t.ordered()
	for i, item := range kept {
		if item.Commit() > lsn {
			return kept[i:], true
		}
	}
	return nil, true
}

// Through returns the commit of the last of the oldest items saw holds for,
// up to the first it does not, or the floor when it does not hold for the
// oldest: a position the tail holds every item after. It is never below the
// floor, which Raise may have put above items the tail still holds.
func (t *Tail[T]) Through(saw func(T) bool) pglogrepl.LSN {
	t.mu.Lock()
	defer t.mu.Unlock()
	lsn := t.floor
	for i := range t.count {
		item := t.ring[(t.head+i)%len(t.ring)]
		if !saw(item) {
			break
		}
		lsn = max(lsn, item.Commit())
	}
	return lsn
}

// Newest returns the last appended item; ok is false when there is none.
func (t *Tail[T]) Newest() (item T, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.count == 0 {
		return item, false
	}
	return t.ring[(t.head+t.count-1)%len(t.ring)], true
}

func (t *Tail[T]) ordered() []T {
	out := make([]T, t.count)
	for i := range out {
		out[i] = t.ring[(t.head+i)%len(t.ring)]
	}
	return out
}
