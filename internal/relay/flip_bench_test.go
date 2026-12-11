package relay

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/event"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

// A cold unread flip in a chat of 10,000 members, 1,000 of them online: one
// transaction updates every member's unread row, while each online page
// follows its own unread rows and one channel's messages, both conditions
// led by the workspace every page shares.
const (
	flipMembers = 10000
	flipOnline  = 1000
)

func flipEntry() *feed.Entry {
	text := func(s string) change.Value { return change.Value{Kind: change.Text, Text: s} }
	tx := &change.Transaction{Xid: 50, CommitLSN: 500, EndLSN: 508}
	for i := range flipMembers {
		row := change.Row{"id": text(fmt.Sprint(i)), "organization_id": text("o1"), "user_id": text(fmt.Sprint("u", i)),
			"channel_id": text("3"), "unread": text("t")}
		old := change.Row{"id": text(fmt.Sprint(i)), "organization_id": text("o1"), "user_id": text(fmt.Sprint("u", i)),
			"channel_id": text("3"), "unread": text("f")}
		tx.Changes = append(tx.Changes, change.Change{Table: change.Table{Schema: "public", Name: "unreads"}, Operation: change.Update,
			Key: old, OldRowKind: change.OldFull, OldRow: old, NewRow: row})
	}
	return &feed.Entry{Tx: tx, Cursor: "c", ID: "i"}
}

func flipRegistrations(b *testing.B) []*registration {
	var regs []*registration
	for i := range flipOnline {
		for _, sub := range []string{
			fmt.Sprintf(`{"resource":"unreads","where":{"and":[{"eq":["organization_id","o1"]},{"eq":["user_id","u%d"]}]}}`, i),
			fmt.Sprintf(`{"resource":"messages","where":{"and":[{"eq":["organization_id","o1"]},{"eq":["channel_id",%d]}]}}`, i%10),
		} {
			var s token.Sub
			if err := json.Unmarshal([]byte(sub), &s); err != nil {
				b.Fatal(err)
			}
			subs, err := token.Compiled([]token.Sub{s})
			if err != nil {
				b.Fatal(err)
			}
			regs = append(regs, &registration{id: fmt.Sprintf("r%05d", len(regs)), subs: subs, fields: []string{"id", "unread", "channel_id"}})
		}
	}
	return regs
}

// BenchmarkFlipEachRegistration is the work per flip of testing every
// registration's own index against the transaction, as before the shared
// index.
func BenchmarkFlipEachRegistration(b *testing.B) {
	entry, regs := flipEntry(), flipRegistrations(b)
	indexes := make([]*match.Index, len(regs))
	for i, r := range regs {
		indexes[i] = match.NewIndex(r.subs)
	}
	for b.Loop() {
		rows := 0
		for i, r := range regs {
			rows += len(event.Projected(entry.Tx, indexes[i], r.fields))
		}
		if rows != flipOnline {
			b.Fatalf("%d rows", rows)
		}
	}
}

// BenchmarkFlipShared is the work per flip of the shared index.
func BenchmarkFlipShared(b *testing.B) {
	entry, regs := flipEntry(), flipRegistrations(b)
	w := newWorker("shop", &feed.Feed{}, nil, nil)
	var ids []string
	for _, r := range regs {
		w.regs[r.id] = r
		w.index.Add(r.id, r.subs)
		ids = append(ids, r.id)
	}
	w.now = func() time.Time { return time.Time{} }
	for b.Loop() {
		for _, r := range regs {
			r.lsn = 0
		}
		items, _ := w.items(entry, ids)
		if len(items) != flipOnline {
			b.Fatalf("%d items", len(items))
		}
	}
}
