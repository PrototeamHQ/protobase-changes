package relay

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
	"github.com/PrototeamHQ/protobase-changes/internal/revoke"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
	"github.com/PrototeamHQ/protobase-changes/internal/visibility"
)

// registration is one live query of a page, as the relay registered it.
type registration struct {
	id     string
	subs   []match.Subscription
	fields []string
	// fieldSet is fields as one text, by which registrations that read alike
	// share a change's projection.
	fieldSet string
	// bundle holds its changes between sends when it asks for at most one
	// send per interval; nil sends each transaction as it comes.
	bundle *bundle
	// revokedBy are the sids of changes.revocations that end it: its
	// session's, none for an anonymous one, and AccessPrefix and its access,
	// when it names one.
	revokedBy []string
	// seen is the snapshot the page read, whose transactions it already has;
	// nil when it resumes from cursor.
	seen   *visibility.Snapshot
	cursor string
	// lsn is where it got to in the feed, once placed.
	lsn pglogrepl.LSN
	// placedAt is when it was placed: the feed's transactions are due to it
	// from then on, or from when the feed took them in, if later.
	placedAt time.Time
	// terms is what it counts toward its app's quota.
	terms int
	// due is whether the transaction the worker matches is one it has not
	// had, and pending its changes of it so far.
	due     bool
	pending []rowChange
	// pendingBytes is a lower bound of the bytes pending takes in an event.
	pendingBytes int
}

// newRegistration checks a register message. reason says why it is
// refused, when it is.
func newRegistration(m Message) (r *registration, reason string) {
	if len(m.Subs) == 0 {
		return nil, "subs lists no subscription"
	}
	subs, err := token.Compiled(m.Subs)
	if errors.Is(err, token.ErrConditions) {
		return nil, "invalid conditions"
	}
	if err != nil {
		return nil, "a subscription names no resource"
	}
	// A sub with no where follows every row of its resource, with no
	// condition to test a change against, so only a where that has nothing to
	// look it up by is refused.
	for _, sub := range subs {
		if sub.Where != nil && !match.LookedUp(sub.Where) {
			return nil, unindexedReason(sub.Resource)
		}
	}
	for _, sub := range m.Subs {
		if sub.Every < 0 || sub.Every > maxEvery {
			return nil, "every must be 0 to 60000 milliseconds"
		}
		if slices.Contains(sub.Key, "") {
			return nil, "a key column has no name"
		}
	}
	if (m.Sid == "") == !m.Anonymous {
		return nil, "a register names a sid or is anonymous, not both"
	}
	if m.Access != nil && *m.Access == "" {
		return nil, "access is empty"
	}
	if (m.Snapshot == "") == (m.Cursor == "") {
		return nil, "a register starts from a snapshot or a cursor, not both"
	}
	r = &registration{id: m.ID, subs: subs, fields: m.Fields, fieldSet: listed(m.Fields),
		bundle: newBundle(m.Subs), revokedBy: revokedBy(m), cursor: m.Cursor, terms: terms(subs, m)}
	if m.Snapshot != "" {
		seen, err := visibility.Parse(m.Snapshot)
		if err != nil {
			return nil, "invalid snapshot"
		}
		r.seen = &seen
	}
	return r, ""
}

// AccessPrefix starts the sid of a revocation that ends every registration
// granted under the access that follows it, such as access:7f3a for the
// registrations whose register names access 7f3a, anonymous or not.
const AccessPrefix = "access:"

// revokedBy are the sids of the revocations that end the registration m
// registers.
func revokedBy(m Message) []string {
	var out []string
	if m.Sid != "" {
		out = append(out, m.Sid)
	}
	if m.Access != nil {
		out = append(out, AccessPrefix+*m.Access)
	}
	return out
}

// revoked reports whether a revocation in force in set ends r.
func (r *registration) revoked(set *revoke.Set, now time.Time) bool {
	return slices.ContainsFunc(r.revokedBy, func(sid string) bool { return set.Revoked(sid, now) })
}

// listed is names as one text that no other list of names shares.
func listed(names []string) string {
	out, err := json.Marshal(names)
	if err != nil {
		panic("relay: a list of strings always encodes")
	}
	return string(out)
}

// terms counts a registration's terms: those of its subscriptions'
// conditions, as match.Terms counts them, but at least one for each, as a
// sub of every row still takes an entry in the index and a test of each
// change of its resource; its subs' key columns and its fields.
func terms(subs []match.Subscription, m Message) int {
	n := len(m.Fields)
	for _, sub := range subs {
		n += max(1, match.Terms(sub.Where))
	}
	for _, sub := range m.Subs {
		n += len(sub.Key)
	}
	return n
}

// unindexedReason is why a live query of resource whose where has no
// equality to look it up by is refused, and how to make it one that is not.
func unindexedReason(resource string) string {
	return fmt.Sprintf("the live query of %s requires no column to equal a value, so every change of %s would be tested against it: "+
		"start its where with eq or in, joined by and at the top, such as on the tenant, the person or the record the page shows", resource, resource)
}

// placement is where a registration starts in its app's feed.
type placement int

const (
	placed placement = iota
	// notReady: the feed's stream has not caught up; it is placed later.
	notReady
	// gap: the feed no longer holds every change after its start.
	gap
	revoked
	invalidCursor
)

// place sets where r starts in f: after its cursor, or after the
// transactions its snapshot saw when it saw everything the feed no longer
// holds.
func (r *registration) place(f *feed.Feed, now time.Time) placement {
	if r.revoked(f.Revoked, now) {
		return revoked
	}
	if r.seen != nil {
		// SnapshotStart fails only with feed.ErrNotReady.
		lsn, ok, err := f.SnapshotStart(*r.seen)
		switch {
		case err != nil:
			return notReady
		case !ok:
			return gap
		}
		r.lsn, r.placedAt = lsn, now
		return placed
	}
	// Open fails only with cursor.ErrInvalid, and Head with feed.ErrNotReady.
	at, err := f.Cursors.Open(r.cursor)
	if err != nil {
		return invalidCursor
	}
	head, err := f.Head()
	if err != nil {
		return notReady
	}
	if at.Epoch != head.Epoch || at.LSN < f.Floor() {
		return gap
	}
	r.lsn, r.placedAt = at.LSN, now
	return placed
}
