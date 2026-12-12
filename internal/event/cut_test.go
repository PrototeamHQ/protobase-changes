package event

import (
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

// cutEntry holds an update of messages cut to its keys, and the marker of
// an oversized transaction that changed messages and audit.log.
func cutEntry() *feed.Entry {
	messages := change.Table{Schema: "public", Name: "messages"}
	id := func(s string) change.Row { return change.Row{"id": {Kind: change.Text, Text: s}} }
	return &feed.Entry{Cursor: "c1", ID: "i1", Tx: &change.Transaction{
		CommitTime: time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC),
		Changes: []change.Change{
			{Table: messages, Operation: change.Update, Key: id("1"), OldRowKind: change.OldKeyOnly, OldRow: id("1"), NewRow: id("2"), TooLarge: true},
		},
		Messages: []change.Message{{Prefix: ActorPrefix, Content: []byte(`{"sub":"u1"}`)}},
		Oversized: &change.Oversized{Tables: []change.TableColumns{
			{Table: messages}, {Table: change.Table{Schema: "audit", Name: "log"}},
		}},
		Cut: []change.Table{messages, {Schema: "audit", Name: "log"}},
	}}
}

func TestADestinationGetsCutChangesWithTheirKeysAndTooLarge(t *testing.T) {
	e, ok := Transaction("https://shop.example", cutEntry(), readable(token.Raw, "messages"))
	if !ok {
		t.Fatal("no event")
	}
	want := `{"changes":[` +
		`{"resource":"messages","operation":"update","key":{"id":"1"},"old":{"id":"1"},"new":{"id":"2"},"actor":{"sub":"u1"},"too_large":true},` +
		`{"resource":"messages","too_large":true}]}`
	if got := encodeData(t, e); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if _, ok := Transaction("https://shop.example", cutEntry(), readable(token.Thin, "people")); ok {
		t.Fatal("a token of another resource got an event")
	}
}

func TestCutTellsWhetherASubscriptionLostRows(t *testing.T) {
	if !Cut(cutEntry().Tx, readable(token.Thin, "audit.log").Subscriptions) {
		t.Fatal("a table of the marker is not cut")
	}
	if Cut(cutEntry().Tx, readable(token.Thin, "people").Subscriptions) {
		t.Fatal("a table the transaction did not change is cut")
	}

}

func TestNamedRaisesTheTypesACutChangeMayRaiseWithTooLarge(t *testing.T) {
	everyMessage := func(resource string, c *change.Change) []string {
		if resource == "messages" && c.TooLarge {
			return []string{"messages.touched"}
		}
		return nil
	}
	got := Named("https://shop.example", cutEntry(), token.Thin, everyMessage)
	if len(got) != 2 || !got[0].Data.Changes[0].TooLarge || got[1].Data.Changes[0].Operation != "" || got[0].ID == got[1].ID {
		t.Fatalf("got %+v, want one event of the cut change and one of the marker", got)
	}
}

func encodeData(t *testing.T, e Event) string {
	t.Helper()
	full := encode(t, e)
	start := len(`{"specversion":"1.0","id":"i1","source":"https://shop.example","type":"protobase.changes.transaction","time":"2026-11-24T10:00:00Z","datacontenttype":"application/json","cursor":"c1","data":`)
	return full[start : len(full)-1]
}
