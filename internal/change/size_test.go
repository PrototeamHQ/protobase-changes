package change

import "testing"

func TestSizeCountsEachValueWithItsName(t *testing.T) {
	c := Change{Key: Row{"id": {Text: "7"}}, NewRow: Row{"id": {Text: "7"}, "body": {Text: "hello"}, "note": {Kind: Null}}}
	want := int64(changeOverhead + 4*valueOverhead + len("id7") + len("id7") + len("bodyhello") + len("note"))
	if got := c.Size(); got != want {
		t.Fatalf("size %d, want %d", got, want)
	}
	m := Message{Prefix: "protobase_actor", Content: []byte(`{"sub":"u1"}`)}
	if got := m.Size(); got != int64(messageOverhead+len(m.Prefix)+len(m.Content)) {
		t.Fatalf("message size %d", got)
	}
}
