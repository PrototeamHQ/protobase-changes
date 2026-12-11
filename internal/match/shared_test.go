package match

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

func subs(t *testing.T, wheres ...string) []Subscription {
	t.Helper()
	out := make([]Subscription, len(wheres))
	for i, where := range wheres {
		out[i] = Subscription{ID: i, Resource: "messages"}
		if where != "" {
			out[i].Where = compile(t, where)
		}
	}
	return out
}

func TestSharedMatchesAsEachOwnersIndex(t *testing.T) {
	owners := map[string][]string{
		"a": {`{"and": [{"eq": ["org", "o1"]}, {"eq": ["channel_id", 3]}]}`},
		"b": {`{"and": [{"eq": ["org", "o1"]}, {"in": ["channel_id", [3, 4]]}]}`, `{"eq": ["author", "u1"]}`},
		"c": {""},
		"d": {`{"or": [{"eq": ["channel_id", 4]}, {"eq": ["author", "u1"]}]}`},
		"e": {`{"and": [{"eq": ["org", "o2"]}, {"eq": ["channel_id", 3]}]}`},
	}
	shared := NewShared()
	for _, owner := range []string{"a", "b", "c", "d", "e"} {
		shared.Add(owner, subs(t, owners[owner]...))
	}
	changes := []change.Change{
		{Operation: change.Insert, NewRow: row("id", "1", "org", "o1", "channel_id", "3", "author", "u2")},
		{Operation: change.Insert, NewRow: row("id", "2", "org", "o1", "channel_id", "4.0", "author", "u1")},
		{Operation: change.Update, OldRowKind: change.OldFull, OldRow: row("id", "3", "org", "o1", "channel_id", "3", "author", "u2"),
			NewRow: row("id", "3", "org", "o1", "channel_id", "5", "author", "u2")},
		{Operation: change.Delete, OldRowKind: change.OldFull, OldRow: row("id", "4", "org", "o2", "channel_id", "3", "author", "u1")},
		{Operation: change.Truncate},
	}
	for i, c := range changes {
		var want []Owned
		for _, owner := range []string{"a", "b", "c", "d", "e"} {
			for _, tag := range NewIndex(subs(t, owners[owner]...)).Match("messages", &c) {
				want = append(want, Owned{Owner: owner, Tag: tag})
			}
		}
		if got := shared.Match("messages", &c, nil); !reflect.DeepEqual(got, want) {
			t.Errorf("change %d: %+v, want %+v", i, got, want)
		}
	}
}

func TestSharedLooksUpByTheLeastSharedEquality(t *testing.T) {
	shared := NewShared()
	for i := range 100 {
		shared.Add(fmt.Sprint(i), subs(t, fmt.Sprintf(`{"and": [{"eq": ["org", "o1"]}, {"eq": ["user_id", "u%d"]}]}`, i)))
	}
	r := shared.resources["messages"]
	// The first owner had nothing to tell its equalities apart by; the rest go by their own user.
	found := 0
	for column := range r.columns {
		r.lookupRow(column, &view{row: row("org", "o1", "user_id", "u7")}, func(*sharedEntry) { found++ })
	}
	if found != 2 {
		t.Errorf("%d candidates, want 2", found)
	}
	if got := shared.Match("messages", &change.Change{Operation: change.Insert, NewRow: row("org", "o1", "user_id", "u7")}, nil); !reflect.DeepEqual(got, []Owned{{Owner: "7", Tag: Tag{ID: 0, Effect: Enter}}}) {
		t.Errorf("match %+v", got)
	}
}

func TestSharedRemoveForgetsTheOwner(t *testing.T) {
	shared := NewShared()
	shared.Add("a", subs(t, `{"in": ["channel_id", [3, 4]]}`, ""))
	shared.Add("b", subs(t, `{"eq": ["channel_id", 3]}`))
	shared.Remove("a")
	insert := change.Change{Operation: change.Insert, NewRow: row("channel_id", "3")}
	if got := shared.Match("messages", &insert, nil); !reflect.DeepEqual(got, []Owned{{Owner: "b", Tag: Tag{ID: 0, Effect: Enter}}}) {
		t.Errorf("match %+v", got)
	}
	shared.Remove("b")
	if len(shared.resources) != 0 || len(shared.owners) != 0 {
		t.Errorf("left %+v %+v", shared.resources, shared.owners)
	}
}
