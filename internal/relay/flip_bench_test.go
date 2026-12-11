package relay

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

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

// BenchmarkChannelMessage is the work of one message to a channel of the
// whole workspace with 1,000 pages online: its insert, which the 100 pages
// with the channel open follow, and its channel's head, which every page's
// sidebar follows bundled to once a second, besides each page's own unread
// rows.
func BenchmarkChannelMessage(b *testing.B) {
	text := func(s string) change.Value { return change.Value{Kind: change.Text, Text: s} }
	w := newWorker("shop", &feed.Feed{}, nil, nil)
	now := time.Unix(1000, 0)
	w.now = func() time.Time { return now }
	var ids []string
	add := func(sub string, fields []string) {
		var s token.Sub
		if err := json.Unmarshal([]byte(sub), &s); err != nil {
			b.Fatal(err)
		}
		subs, err := token.Compiled([]token.Sub{s})
		if err != nil {
			b.Fatal(err)
		}
		r := &registration{id: fmt.Sprintf("r%05d", len(ids)), subs: subs, fields: fields, bundle: newBundle([]token.Sub{s})}
		w.regs[r.id] = r
		w.index.Add(r.id, r.subs)
		ids = append(ids, r.id)
	}
	for i := range flipOnline {
		add(fmt.Sprintf(`{"resource":"unreads","where":{"and":[{"in":["organization_id",["o1"]]},{"eq":["user_id","u%d"]}]}}`, i), []string{"last_read_id", "mention_count"})
		add(fmt.Sprintf(`{"resource":"messages","where":{"and":[{"in":["organization_id",["o1"]]},{"eq":["channel_id",%d]}]}}`, i%10), []string{"id", "body"})
		add(`{"resource":"channel_heads","where":{"and":[{"in":["organization_id",["o1"]]},{"in":["channel_id",[0,1,2,3,4,5,6,7,8,9]]}]},"every":1000,"key":["channel_id"]}`, []string{"channel_id", "last_message_id"})
	}
	slices.Sort(ids)
	message := 0
	for b.Loop() {
		message++
		id := fmt.Sprint(message)
		head := change.Row{"channel_id": text("3"), "organization_id": text("o1"), "last_message_id": text(id)}
		tx := &change.Transaction{Xid: uint32(message), CommitLSN: pglogrepl.LSN(message * 10), EndLSN: pglogrepl.LSN(message*10 + 8), Changes: []change.Change{
			{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
				NewRow: change.Row{"id": text(id), "organization_id": text("o1"), "channel_id": text("3"), "body": text("hi")}},
			{Table: change.Table{Schema: "public", Name: "channel_heads"}, Operation: change.Update, OldRowKind: change.OldFull, OldRow: head, NewRow: head},
		}}
		// Ten messages a second: every tenth a tick when the bundles go.
		now = now.Add(100 * time.Millisecond)
		items, _ := w.items(&feed.Entry{Tx: tx, Cursor: "c", ID: "i"}, ids)
		if len(items) < 100 {
			b.Fatalf("%d items", len(items))
		}
		for _, id := range ids {
			if r := w.regs[id]; r.bundle != nil {
				r.bundle.flush(now)
			}
		}
	}
}
