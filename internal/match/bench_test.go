package match

import (
	"fmt"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// BenchmarkIntegerConditions tests a row against the conditions a chat page
// holds: its workspace and channel, and the channels of its sidebar.
func BenchmarkIntegerConditions(b *testing.B) {
	conditions := []*Condition{
		compile(b, `{"and": [{"eq": ["organization_id", 1]}, {"eq": ["channel_id", 3]}]}`),
		compile(b, `{"in": ["channel_id", [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]]}`),
		compile(b, `{"between": ["id", 1000, 2000]}`),
	}
	row := view{row: change.Row{"id": text("1500"), "organization_id": text("1"), "channel_id": text("9")}}
	for b.Loop() {
		for _, c := range conditions {
			if c.eval(row) == missing {
				b.Fatal("missing")
			}
		}
	}
}

// BenchmarkIntegerLookup matches one insert against 1,000 subscriptions, each
// looked up by its channel's integer id.
func BenchmarkIntegerLookup(b *testing.B) {
	wheres := make([]string, 1000)
	for i := range wheres {
		wheres[i] = fmt.Sprintf(`{"eq": ["channel_id", %d]}`, i)
	}
	ix := index(b, wheres...)
	insert := &change.Change{Operation: change.Insert, NewRow: row("id", "1", "channel_id", "500")}
	for b.Loop() {
		if len(ix.Match("messages", insert)) != 1 {
			b.Fatal("no match")
		}
	}
}

// BenchmarkSharedManyIndexedColumns matches one insert of a row of two
// columns against 10,000 subscriptions, each looked up by a column of its
// own that the row lacks.
func BenchmarkSharedManyIndexedColumns(b *testing.B) {
	wheres := make([]string, 10000)
	for i := range wheres {
		wheres[i] = fmt.Sprintf(`{"eq": ["absent_%d", 1]}`, i)
	}
	shared := NewShared()
	shared.Add("a", subs(b, wheres...))
	insert := &change.Change{Operation: change.Insert, NewRow: row("id", "1", "channel_id", "3")}
	var hits []Owned
	for b.Loop() {
		if hits = shared.Match("messages", insert, hits[:0]); len(hits) != 0 {
			b.Fatal("matched")
		}
	}
}
