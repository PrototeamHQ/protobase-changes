package relay

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pglogrepl"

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
		if len(items) == 0 {
			continue
		}
		if err := w.send(ctx, w.event(entry, items)); err != nil {
			return err
		}
	}
	return w.flush(ctx, ids)
}

// The bounds of the work one transaction makes when the app's config sets
// none: the rows of it a live query is sent, and the live queries one of its
// rows is sent to.
const (
	defaultTransactionRows = 500
	defaultChangeQueries   = 10000
)

// projection is what a change shows to one set of fields from one side of
// it, which every registration that reads it alike shares.
type projection struct {
	fields      string
	wasIn, isIn bool
}

// items are what entry holds for the registrations ids that have not had it
// yet, moving them past it: the changes each may read, found for all of
// them at once in the shared index. A registration with a bundle gets them
// now or later, by flush. over are the registrations that would take more
// work than the app's bounds, which get none of the transaction: those it
// changes more rows of than the rows bound, and those of a row that
// concerns more registrations than the queries bound.
func (w *worker) items(entry *feed.Entry, ids []string) (items []Entry, over []string) {
	due := map[string]bool{}
	for _, id := range ids {
		r := w.regs[id]
		if entry.Commit() <= r.lsn {
			continue
		}
		r.lsn = entry.Commit()
		if r.seen != nil && r.seen.Saw(entry.Tx.Xid) {
			continue
		}
		due[id] = true
	}
	if len(due) == 0 {
		return nil, nil
	}

	bound := cmp.Or(w.feed.App.LiveTransactionRows, defaultTransactionRows)
	fanout := cmp.Or(w.feed.App.LiveChangeQueries, defaultChangeQueries)
	changes := map[string][]rowChange{}
	projected := map[projection]event.Change{}
	// The name of the changed row by each set of key columns, which bundles
	// that name rows alike share.
	names := map[string]string{}
	for i := range entry.Tx.Changes {
		c := &entry.Tx.Changes[i]
		resource, ok := event.Resource(c.Table)
		if !ok {
			continue
		}
		w.hits = w.index.Match(resource, c, w.hits[:0])
		clear(projected)
		clear(names)
		wide := owners(w.hits) > fanout
		for start := 0; start < len(w.hits); {
			owner := w.hits[start].Owner
			end := start + 1
			for end < len(w.hits) && w.hits[end].Owner == owner {
				end++
			}
			hits := w.hits[start:end]
			start = end
			if !due[owner] {
				continue
			}
			if wide || len(changes[owner]) == bound {
				delete(due, owner)
				delete(changes, owner)
				over = append(over, owner)
				continue
			}
			tags := make([]match.Tag, len(hits))
			for j, hit := range hits {
				tags[j] = hit.Tag
			}
			r := w.regs[owner]
			wasIn, isIn := event.Sides(tags)
			key := projection{fields: r.fieldSet, wasIn: wasIn, isIn: isIn}
			shown, ok := projected[key]
			if !ok {
				shown = event.Project(c, resource, tags, r.fields)
				projected[key] = shown
			}
			shown.Subscriptions = tags
			rc := rowChange{change: shown}
			if r.bundle != nil {
				columns := r.bundle.columns(resource)
				name, ok := names[columns]
				if !ok {
					name = r.bundle.row(resource, c)
					names[columns] = name
				}
				rc.row = name
			}
			changes[owner] = append(changes[owner], rc)
		}
	}

	now := w.now()
	for _, id := range ids {
		if len(changes[id]) == 0 {
			continue
		}
		var out []event.Change
		if b := w.regs[id].bundle; b != nil {
			out = b.take(entry, changes[id], now)
		} else {
			out = make([]event.Change, len(changes[id]))
			for j, c := range changes[id] {
				out[j] = c.change
			}
		}
		if len(out) > 0 {
			items = append(items, Entry{ID: id, Cursor: entry.Cursor, Changes: out})
		}
	}
	return items, over
}

// flush sends, as one event, what the bundles of the registrations ids held
// once their time came.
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
	if len(items) == 0 {
		return nil
	}
	return w.send(ctx, w.event(last, items))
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

// event is the event of entry's transaction with items.
func (w *worker) event(entry *feed.Entry, items []Entry) Event {
	return Event{
		SpecVersion: "1.0", ID: entry.ID, Source: w.feed.App.Issuer, Type: event.TransactionType,
		Time: entry.Tx.CommitTime.UTC().Format(time.RFC3339Nano), DataContentType: "application/json",
		App: w.app, Data: Data{Registrations: items},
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
	for _, id := range slices.Clone(w.sortedIDs()) {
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
	for _, id := range slices.Clone(w.sortedIDs()) {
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

// owners counts the owners of hits, which are ordered by owner.
func owners(hits []match.Owned) int {
	n := 0
	for i := range hits {
		if i == 0 || hits[i].Owner != hits[i-1].Owner {
			n++
		}
	}
	return n
}

// sortedIDs are the placed registrations' ids in order, kept until one comes
// or goes. A caller that drops registrations while it goes through them
// goes through a copy.
func (w *worker) sortedIDs() []string {
	if w.ids == nil {
		w.ids = slices.Sorted(maps.Keys(w.regs))
	}
	return w.ids
}
