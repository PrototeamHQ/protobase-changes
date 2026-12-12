package match

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

func subs(t testing.TB, wheres ...string) []Subscription {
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

// eachOwnersIndex is what the owners' own indexes find for c, as Shared
// orders it.
func eachOwnersIndex(t *testing.T, owners map[string][]string, order []string, c *change.Change) []Owned {
	var want []Owned
	for _, owner := range order {
		for _, tag := range NewIndex(subs(t, owners[owner]...)).Match("messages", c) {
			want = append(want, Owned{Owner: owner, Tag: tag})
		}
	}
	return want
}

func TestSharedMatchesAsEachOwnersIndex(t *testing.T) {
	owners := map[string][]string{
		"a": {`{"and": [{"eq": ["org", "o1"]}, {"eq": ["channel_id", 3]}]}`},
		"b": {`{"and": [{"eq": ["org", "o1"]}, {"in": ["channel_id", [3, 4]]}]}`, `{"eq": ["author", "u1"]}`},
		"c": {""},
		"d": {`{"or": [{"eq": ["channel_id", 4]}, {"eq": ["author", "u1"]}]}`},
		"e": {`{"and": [{"eq": ["org", "o2"]}, {"eq": ["channel_id", 3]}]}`},
	}
	order := []string{"a", "b", "c", "d", "e"}
	shared := NewShared()
	for _, owner := range order {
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
		if got, want := shared.Match("messages", &c, nil), eachOwnersIndex(t, owners, order, &c); !reflect.DeepEqual(got, want) {
			t.Errorf("change %d: %+v, want %+v", i, got, want)
		}
	}
}

// TestSharedMatchesAsEachOwnersIndexAtRandom draws owners, their conditions
// and changes from a few columns and values, so they overlap often, and
// checks Shared against each owner's own index as owners come and go.
func TestSharedMatchesAsEachOwnersIndexAtRandom(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	value := func() string { return fmt.Sprint(rng.IntN(4)) }
	term := func() string {
		column := []string{"org", "channel_id", "author"}[rng.IntN(3)]
		switch rng.IntN(4) {
		case 0:
			return fmt.Sprintf(`{"eq": [%q, %s]}`, column, value())
		case 1:
			return fmt.Sprintf(`{"in": [%q, [%s, %s]]}`, column, value(), value())
		case 2:
			return fmt.Sprintf(`{"gt": [%q, %s]}`, column, value())
		}
		return fmt.Sprintf(`{"or": [{"eq": [%q, %s]}, {"is_null": %q}]}`, column, value(), column)
	}
	where := func() string {
		if rng.IntN(8) == 0 {
			return ""
		}
		return fmt.Sprintf(`{"and": [%s, %s]}`, term(), term())
	}
	newRow := func() change.Row {
		r := row("id", value())
		for _, column := range []string{"org", "channel_id", "author"} {
			if rng.IntN(6) == 0 {
				r[column] = null
			} else {
				r[column] = text(value())
			}
		}
		return r
	}

	owners := map[string][]string{}
	var order []string
	shared := NewShared()
	for round := range 200 {
		owner := fmt.Sprintf("o%03d", rng.IntN(40))
		if _, ok := owners[owner]; ok {
			shared.Remove(owner)
			delete(owners, owner)
		} else {
			owners[owner] = []string{where(), where()}
			shared.Add(owner, subs(t, owners[owner]...))
		}
		order = order[:0]
		for o := range 40 {
			if _, ok := owners[fmt.Sprintf("o%03d", o)]; ok {
				order = append(order, fmt.Sprintf("o%03d", o))
			}
		}
		c := change.Change{Operation: change.Insert, NewRow: newRow()}
		switch rng.IntN(3) {
		case 1:
			c = change.Change{Operation: change.Update, OldRowKind: change.OldFull, OldRow: newRow(), NewRow: newRow()}
		case 2:
			c = change.Change{Operation: change.Delete, OldRowKind: change.OldFull, OldRow: newRow()}
		}
		if got, want := shared.Match("messages", &c, nil), eachOwnersIndex(t, owners, order, &c); !reflect.DeepEqual(got, want) {
			t.Fatalf("round %d, change %+v: %+v, want %+v", round, c, got, want)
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
	if r.columns["org"] != 1 || r.columns["user_id"] != 99 {
		t.Errorf("looked up by %v", r.columns)
	}
	if got := shared.Match("messages", &change.Change{Operation: change.Insert, NewRow: row("org", "o1", "user_id", "u7")}, nil); !reflect.DeepEqual(got, []Owned{{Owner: "7", Tag: Tag{ID: 0, Effect: Enter}}}) {
		t.Errorf("match %+v", got)
	}
}

// TestSharedLooksUpNoMoreColumnsThanTheRowHas holds subscriptions looked up
// by 10,000 columns the rows lack, which once cost each change 10,000
// lookups that tested nothing.
func TestSharedLooksUpNoMoreColumnsThanTheRowHas(t *testing.T) {
	owners := map[string][]string{"a": {`{"eq": ["channel_id", 3]}`}, "b": nil}
	for i := range 10000 {
		owners["b"] = append(owners["b"], fmt.Sprintf(`{"eq": ["absent_%d", 1]}`, i))
	}
	order := []string{"a", "b"}
	shared := NewShared()
	for _, owner := range order {
		shared.Add(owner, subs(t, owners[owner]...))
	}
	r := shared.resources["messages"]
	looked := 0
	r.eachColumn(&view{row: row("id", "1", "channel_id", "3")}, func(string) { looked++ })
	if looked != 1 {
		t.Errorf("looked up %d columns, want 1", looked)
	}
	changes := []change.Change{
		{Operation: change.Insert, NewRow: row("id", "1", "channel_id", "3")},
		{Operation: change.Update, OldRowKind: change.OldFull, OldRow: row("id", "2", "channel_id", "3", "absent_7", "1"),
			NewRow: row("id", "2", "channel_id", "4", "absent_7", "1")},
	}
	for i, c := range changes {
		if got, want := shared.Match("messages", &c, nil), eachOwnersIndex(t, owners, order, &c); !reflect.DeepEqual(got, want) || len(got) == 0 {
			t.Errorf("change %d: %+v, want %+v", i, got, want)
		}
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
