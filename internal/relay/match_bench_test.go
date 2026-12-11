package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

// A chat of 10,000 members with 1,000 of them online. Each online page
// follows its own unread rows and the messages of one of 10 channels, both
// led by the workspace every page shares.
const (
	benchMembers = 10000
	benchOnline  = 1000
)

// benchNow is the bench worker's clock, which every transaction came in at.
var benchNow = time.Unix(1000, 0)

func benchText(s string) change.Value { return change.Value{Kind: change.Text, Text: s} }

// benchWorker is a worker with the online pages' registrations placed, and
// their ids.
func benchWorker(b *testing.B, subsOf func(page int) []string) (*worker, []string) {
	b.Helper()
	w := newWorker("shop", &feed.Feed{}, NewQuota(config.Live{}), nil, func() time.Time { return benchNow })
	for page := range benchOnline {
		for _, sub := range subsOf(page) {
			var s token.Sub
			if err := json.Unmarshal([]byte(sub), &s); err != nil {
				b.Fatal(err)
			}
			subs, err := token.Compiled([]token.Sub{s})
			if err != nil {
				b.Fatal(err)
			}
			r := &registration{id: fmt.Sprintf("r%05d", len(w.regs)), subs: subs, fields: []string{"id", "unread", "body"},
				bundle: newBundle([]token.Sub{s})}
			w.regs[r.id] = r
			w.index.Add(r.id, r.subs)
		}
	}
	return w, w.sortedIDs()
}

func pageSubs(page int) []string {
	return []string{
		fmt.Sprintf(`{"resource":"unreads","where":{"and":[{"eq":["organization_id",1]},{"eq":["user_id","u%d"]}]}}`, page),
		fmt.Sprintf(`{"resource":"messages","where":{"and":[{"eq":["organization_id",1]},{"eq":["channel_id",%d]}]}}`, page%10),
	}
}

// BenchmarkFlip matches one transaction that updates every member's unread
// row, such as marking a channel unread for the whole workspace.
func BenchmarkFlip(b *testing.B) {
	w, ids := benchWorker(b, pageSubs)
	tx := &change.Transaction{Xid: 50, CommitLSN: 500, EndLSN: 508}
	for i := range benchMembers {
		row := func(unread string) change.Row {
			return change.Row{"id": benchText(fmt.Sprint(i)), "organization_id": benchText("1"),
				"user_id": benchText(fmt.Sprint("u", i)), "unread": benchText(unread)}
		}
		tx.Changes = append(tx.Changes, change.Change{Table: change.Table{Schema: "public", Name: "unreads"}, Operation: change.Update,
			Key: row("f"), OldRowKind: change.OldFull, OldRow: row("f"), NewRow: row("t")})
	}
	entry := &feed.Entry{Tx: tx, Cursor: "c", ID: "i", At: benchNow}
	for b.Loop() {
		for _, r := range w.regs {
			r.lsn = 0
		}
		if items, _ := w.items(entry, ids); len(items) != benchOnline {
			b.Fatalf("%d items", len(items))
		}
	}
}

// BenchmarkChannelMessage matches one message to a channel, which the 100
// pages with that channel open follow.
func BenchmarkChannelMessage(b *testing.B) {
	w, ids := benchWorker(b, pageSubs)
	message := 0
	for b.Loop() {
		message++
		tx := &change.Transaction{Xid: uint32(message), CommitLSN: pglogrepl.LSN(message * 10), EndLSN: pglogrepl.LSN(message*10 + 8),
			Changes: []change.Change{{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
				NewRow: change.Row{"id": benchText(fmt.Sprint(message)), "organization_id": benchText("1"),
					"channel_id": benchText("3"), "body": benchText("hi")}}}}
		if items, _ := w.items(&feed.Entry{Tx: tx, Cursor: "c", ID: "i", At: benchNow}, ids); len(items) != benchOnline/10 {
			b.Fatalf("%d items", len(items))
		}
	}
}

// BenchmarkChannelMessageWithBundledSidebars matches one message to a channel
// as BenchmarkChannelMessage does, and the update of its channel's head,
// which every page's sidebar follows bundled to once a second. Ten messages
// come a second, so every tenth is a tick when the bundles go.
func BenchmarkChannelMessageWithBundledSidebars(b *testing.B) {
	w, ids := benchWorker(b, func(page int) []string {
		return append(pageSubs(page),
			`{"resource":"channel_heads","where":{"and":[{"eq":["organization_id",1]},{"in":["channel_id",[0,1,2,3,4,5,6,7,8,9]]}]},"every":1000,"key":["channel_id"]}`)
	})
	now := time.Unix(1000, 0)
	w.now = func() time.Time { return now }
	message := 0
	for b.Loop() {
		message++
		head := change.Row{"channel_id": benchText("3"), "organization_id": benchText("1"), "last_message_id": benchText(fmt.Sprint(message))}
		tx := &change.Transaction{Xid: uint32(message), CommitLSN: pglogrepl.LSN(message * 10), EndLSN: pglogrepl.LSN(message*10 + 8),
			Changes: []change.Change{
				{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
					NewRow: change.Row{"id": benchText(fmt.Sprint(message)), "organization_id": benchText("1"),
						"channel_id": benchText("3"), "body": benchText("hi")}},
				{Table: change.Table{Schema: "public", Name: "channel_heads"}, Operation: change.Update,
					OldRowKind: change.OldFull, OldRow: head, NewRow: head},
			}}
		now = now.Add(100 * time.Millisecond)
		if items, _ := w.items(&feed.Entry{Tx: tx, Cursor: "c", ID: "i", At: benchNow}, ids); len(items) < benchOnline/10 {
			b.Fatalf("%d items", len(items))
		}
		for _, id := range ids {
			if r := w.regs[id]; r.bundle != nil {
				r.bundle.flush(now)
			}
		}
	}
}

// BenchmarkWideTransaction matches one transaction that inserts 10,000
// messages of the workspace against 1,000 pages whose conditions only the
// workspace can look up, and none of which the rows meet. Without bounds
// each row tests every page; under the default bounds, matching stops once
// it tested a million terms and those pages read again.
func BenchmarkWideTransaction(b *testing.B) {
	tx := &change.Transaction{Xid: 50, CommitLSN: 500, EndLSN: 508}
	for i := range benchMembers {
		tx.Changes = append(tx.Changes, change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Insert,
			NewRow: change.Row{"id": benchText(fmt.Sprint(i)), "organization_id": benchText("1"), "author": benchText("u0")}})
	}
	entry := &feed.Entry{Tx: tx, Cursor: "c", ID: "i", At: benchNow}
	for _, bounded := range []bool{false, true} {
		b.Run(fmt.Sprintf("bounded=%v", bounded), func(b *testing.B) {
			w, ids := benchWorker(b, func(page int) []string {
				return []string{fmt.Sprintf(`{"resource":"messages","where":{"and":[{"eq":["organization_id",1]},{"neq":["author","u%d"]},{"gt":["id",%d]}]}}`, page, 1<<30)}
			})
			if !bounded {
				w.feed.App.Live.TransactionTests = intPtr(1 << 40)
			}
			for b.Loop() {
				b.StopTimer()
				for _, id := range ids {
					w.regs[id].lsn = 0
					w.index.Remove(id)
					w.index.Add(id, w.regs[id].subs)
				}
				b.StartTimer()
				w.items(entry, ids)
			}
		})
	}
}

// BenchmarkLargeRows matches and sends one transaction of 20 rows of 1 MB
// to 50 pages that read every row: their entries pass the 16 MiB of an
// event, so each page ends with gap.
func BenchmarkLargeRows(b *testing.B) {
	tx := &change.Transaction{Xid: 50, CommitLSN: 500, EndLSN: 508}
	for i := range 20 {
		id := benchText(fmt.Sprint(i))
		tx.Changes = append(tx.Changes, change.Change{Table: change.Table{Schema: "public", Name: "blobs"}, Operation: change.Insert,
			Key: change.Row{"id": id}, NewRow: change.Row{"id": id, "tenant": benchText("1"), "data": benchText(strings.Repeat("x", 1<<20))}})
	}
	entry := &feed.Entry{Tx: tx, Cursor: "c", ID: "i", At: benchNow}
	sub := token.Sub{Resource: "blobs", Where: json.RawMessage(`{"eq":["tenant",1]}`)}
	subs, err := token.Compiled([]token.Sub{sub})
	if err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		w := newWorker("shop", &feed.Feed{}, NewQuota(config.Live{}), func(context.Context, any) error { return nil }, func() time.Time { return benchNow })
		for page := range 50 {
			r := &registration{id: fmt.Sprint("b", page), subs: subs, fields: []string{"data"}}
			w.regs[r.id] = r
			w.index.Add(r.id, r.subs)
		}
		items, over := w.items(entry, w.sortedIDs())
		for _, id := range over {
			w.drop(id)
		}
		if err := w.sendEntries(context.Background(), entry, items); err != nil {
			b.Fatal(err)
		}
		if len(w.regs) != 0 {
			b.Fatalf("%d pages still registered", len(w.regs))
		}
	}
}
