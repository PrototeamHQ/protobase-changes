package relay

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/event"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
)

// deliver sends each transaction after where the registrations got to as
// one event with an entry for each registration it concerns. A
// registration the feed no longer holds every change for gets gap, and one
// whose session was revoked gets revoked.
func (w *worker) deliver(ctx context.Context) error {
	var entries []*feed.Entry
	for {
		if len(w.regs) == 0 {
			return nil
		}
		var ok bool
		if entries, ok = w.feed.Since(w.lowest()); ok {
			break
		}
		if err := w.dropBelow(ctx, w.feed.Floor()); err != nil {
			return err
		}
	}
	// Checked after reading: a revocation is recorded before its
	// transaction is held, so nothing read here committed after it.
	if err := w.dropRevoked(ctx); err != nil {
		return err
	}
	ids := w.sortedIDs()
	for _, entry := range entries {
		items, over := w.items(entry, ids)
		for _, id := range over {
			w.drop(id)
			if err := w.notice(ctx, GapType, id, ""); err != nil {
				return err
			}
		}
		if len(over) > 0 {
			ids = w.sortedIDs()
		}
		if err := w.sendEntries(ctx, entry, items); err != nil {
			return err
		}
		ids = w.sortedIDs()
	}
	return w.flush(ctx, ids)
}

// projection is what a change shows to one set of fields from one side of
// it, which every registration that reads it alike shares.
type projection struct {
	fields      string
	wasIn, isIn bool
}

// items are what entry holds for the registrations ids that have not had it
// yet, moving them past it: the changes each may read, in commit order,
// found for all of them at once in the shared index. They come in the order
// of ids, and leave out the registrations the entry concerns not at all. A
// registration with a bundle gets its changes now or later, by flush.
//
// over are the registrations, in order, past the app's live bounds or the
// worker's bound of an event: those the transaction has been due to for
// longer than Live.Lag, those it changes more rows of than Live.Rows, those
// without a bundle whose changes of it are sure to pass maxEvent, and, once
// matching it
// tested Live.Tests terms, those of a table the rest of it changes. They get none of the
// transaction, and leave the index at once, so the rest of it tests them no
// more.
func (w *worker) items(entry *feed.Entry, ids []string) (items []Entry, over []string) {
	now, lag := w.now(), w.feed.App.Live.Lag()
	due := 0
	for _, id := range ids {
		r := w.regs[id]
		r.due, r.pending, r.pendingBytes = false, nil, 0
		if entry.Commit() <= r.lsn {
			continue
		}
		r.lsn = entry.Commit()
		if r.seen != nil && r.seen.Saw(entry.Tx.Xid) {
			continue
		}
		if now.Sub(dueSince(entry, r)) > lag {
			w.overBound(r)
			over = append(over, id)
			continue
		}
		r.due = true
		due++
	}
	if due == 0 {
		return nil, over
	}
	// The service holds only the keys of the changes of a table it cut, or
	// none of them: its live queries read again, all found in one pass.
	if len(entry.Tx.Cut) > 0 {
		over = append(over, w.dueOn(entry.Tx.Cut, ids)...)
	}
	rows, budget := w.feed.App.Live.Rows(), uint64(w.feed.App.Live.Tests())
	tested := w.index.Tests()

	projected := map[projection]sizedChange{}
	// The name of the changed row by each set of key columns, which bundles
	// that name rows alike share.
	names := map[string]string{}
	for i := range entry.Tx.Changes {
		if w.index.Tests()-tested > budget {
			over = append(over, w.dueOn(tablesOf(entry.Tx.Changes[i:]), ids)...)
			break
		}
		c := &entry.Tx.Changes[i]
		resource, ok := event.Resource(c.Table)
		if !ok {
			continue
		}
		// A row cut to its key meets no condition the service can test, and
		// the live queries of its table are out already.
		if c.TooLarge {
			continue
		}
		w.hits = w.index.Match(resource, c, w.hits[:0])
		clear(projected)
		clear(names)
		for start := 0; start < len(w.hits); {
			end := start + 1
			for end < len(w.hits) && w.hits[end].Owner == w.hits[start].Owner {
				end++
			}
			hits := w.hits[start:end]
			start = end
			r := w.regs[hits[0].Owner]
			if !r.due {
				continue
			}
			if len(r.pending) == rows {
				w.overBound(r)
				over = append(over, r.id)
				continue
			}
			tags := make([]match.Tag, len(hits))
			for j, hit := range hits {
				tags[j] = hit.Tag
			}
			wasIn, isIn := event.Sides(tags)
			key := projection{fields: r.fieldSet, wasIn: wasIn, isIn: isIn}
			shown, ok := projected[key]
			if !ok {
				shown.change = event.Project(c, resource, tags, r.fields)
				shown.size = shown.change.MinSize()
				projected[key] = shown
			}
			// Changes sure to make an entry past an event's bound go no further.
			// A bundle's may merge into fewer, so the entry it sends decides.
			if r.pendingBytes += shown.size; r.bundle == nil && r.pendingBytes > w.maxEvent {
				w.overBound(r)
				over = append(over, r.id)
				continue
			}
			shown.change.Subscriptions = tags
			rc := rowChange{change: shown.change}
			if r.bundle != nil {
				columns := r.bundle.columns(resource)
				name, ok := names[columns]
				if !ok {
					name = r.bundle.row(resource, c)
					names[columns] = name
				}
				rc.row = name
			}
			r.pending = append(r.pending, rc)
		}
	}

	for _, id := range ids {
		r := w.regs[id]
		if len(r.pending) == 0 {
			continue
		}
		var out []event.Change
		if r.bundle != nil {
			out = r.bundle.take(entry, r.pending, now)
		} else {
			out = make([]event.Change, len(r.pending))
			for i, c := range r.pending {
				out[i] = c.change
			}
		}
		r.pending = nil
		if len(out) > 0 {
			items = append(items, Entry{ID: id, Cursor: entry.Cursor, Changes: out})
		}
	}
	slices.Sort(over)
	return items, over
}

// dueSince is when entry became due to r: when the feed took it in, or
// when r was placed, if later.
func dueSince(entry *feed.Entry, r *registration) time.Time {
	if r.placedAt.After(entry.At) {
		return r.placedAt
	}
	return entry.At
}

// sizedChange is a projected change, with the lower bound of its size.
type sizedChange struct {
	change event.Change
	size   int
}

// overBound takes the due registration r out of the transaction being
// matched and out of the index.
func (w *worker) overBound(r *registration) {
	r.due, r.pending, r.pendingBytes = false, nil, 0
	w.index.Remove(r.id)
}

// tablesOf lists the tables changes change.
func tablesOf(changes []change.Change) []change.Table {
	tables := make([]change.Table, len(changes))
	for i := range changes {
		tables[i] = changes[i].Table
	}
	return tables
}

// dueOn takes the due registrations of ids with a subscription to one of
// tables out of the transaction being matched, as overBound does, and
// returns them.
func (w *worker) dueOn(tables []change.Table, ids []string) []string {
	resources := map[string]bool{}
	for _, t := range tables {
		if resource, ok := event.Resource(t); ok {
			resources[resource] = true
		}
	}
	var out []string
	for _, id := range ids {
		r := w.regs[id]
		if r.due && slices.ContainsFunc(r.subs, func(s match.Subscription) bool { return resources[s.Resource] }) {
			w.overBound(r)
			out = append(out, id)
		}
	}
	return out
}

// flush sends, as one event, what the bundles of the registrations ids held
// once their time came. The event is the latest transaction's that a bundle
// holds a change of, and each entry carries the cursor of the latest one its
// own bundle holds a change of.
func (w *worker) flush(ctx context.Context, ids []string) error {
	now := w.now()
	var items []Entry
	var last *feed.Entry
	for _, id := range ids {
		b := w.regs[id].bundle
		if b == nil {
			continue
		}
		changes, entry := b.flush(now)
		if changes == nil {
			continue
		}
		items = append(items, Entry{ID: id, Cursor: entry.Cursor, Changes: changes})
		if last == nil || entry.Commit() > last.Commit() {
			last = entry
		}
	}
	return w.sendEntries(ctx, last, items)
}

// nextFlush is when the earliest bundle's held changes go; ok is false when
// none holds any.
func (w *worker) nextFlush() (next time.Time, ok bool) {
	for _, r := range w.regs {
		if r.bundle == nil {
			continue
		}
		if at, held := r.bundle.due(); held && (!ok || at.Before(next)) {
			next, ok = at, true
		}
	}
	return next, ok
}

// envelope is the attributes of the event of entry's transaction.
func (w *worker) envelope(entry *feed.Entry) Envelope {
	return Envelope{
		SpecVersion: "1.0", ID: entry.ID, Source: w.feed.App.Issuer, Type: event.TransactionType,
		Time: entry.Tx.CommitTime.UTC().Format(time.RFC3339Nano), DataContentType: "application/json",
		App: w.app,
	}
}

func (w *worker) lowest() (low pglogrepl.LSN) {
	first := true
	for _, r := range w.regs {
		if first || r.lsn < low {
			low, first = r.lsn, false
		}
	}
	return low
}

// dropBelow ends the registrations that got to before floor with gap.
func (w *worker) dropBelow(ctx context.Context, floor pglogrepl.LSN) error {
	for _, id := range w.sortedIDs() {
		if w.regs[id].lsn >= floor {
			continue
		}
		w.drop(id)
		if err := w.notice(ctx, GapType, id, ""); err != nil {
			return err
		}
	}
	return nil
}

// dropRevoked ends the registrations whose session was revoked with revoked.
func (w *worker) dropRevoked(ctx context.Context) error {
	now := w.now()
	for _, id := range w.sortedIDs() {
		sid := w.regs[id].sid
		if sid == "" || !w.feed.Revoked.Revoked(sid, now) {
			continue
		}
		w.drop(id)
		if err := w.notice(ctx, RevokedType, id, ""); err != nil {
			return err
		}
	}
	return nil
}

// sortedIDs are the placed registrations' ids in order, kept until one comes
// or goes. Dropping a registration leaves a slice it returned as it was, so a
// caller may drop registrations while it goes through one.
func (w *worker) sortedIDs() []string {
	if w.ids == nil {
		w.ids = slices.Sorted(maps.Keys(w.regs))
	}
	return w.ids
}
