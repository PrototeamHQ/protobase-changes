package relay

import (
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// onNotes registers id on the notes resource, which the tests do not change.
func onNotes(id string, f map[string]any) map[string]any {
	m := register(id, f)
	m["subs"] = []map[string]any{{"resource": "notes", "where": inRoom}}
	return m
}

func TestARowCutToItsKeyEndsTheLiveQueriesOfItsTableWithGap(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.post(register("messages", map[string]any{"cursor": seal(f, 100)}))
	r.post(onNotes("notes", map[string]any{"cursor": seal(f, 100)}))
	expect(t, r.step())
	insert(f, 11, 110, change.Change{Table: change.Table{Schema: "public", Name: "messages"}, Operation: change.Update,
		Key: change.Row{"id": {Kind: change.Text, Text: "12"}}, TooLarge: true})
	expect(t, r.step(), "gap messages")
	if _, ok := r.w.regs["notes"]; !ok {
		t.Fatal("the query of another table ended")
	}
}

func TestAnOversizedTransactionEndsTheLiveQueriesOfItsTablesWithGap(t *testing.T) {
	f := newFeed(t, 10)
	r := newRelay(t, f)
	r.post(register("messages", map[string]any{"cursor": seal(f, 100)}))
	r.post(onNotes("notes", map[string]any{"cursor": seal(f, 100)}))
	expect(t, r.step())
	f.Append(&change.Transaction{Xid: 11, CommitLSN: 110, EndLSN: 118, Oversized: &change.Oversized{
		Tables: []change.TableColumns{{Table: change.Table{Schema: "public", Name: "messages"}}}, Changes: 1000000, Bytes: 1 << 30,
	}})
	expect(t, r.step(), "gap messages")
	insert(f, 12, 120)
	expect(t, r.step())
	if _, ok := r.w.regs["notes"]; !ok {
		t.Fatal("the query of another table ended")
	}
}
