package event

import (
	"encoding/json"
	"testing"
)

func TestMinSizeIsAtMostTheJSON(t *testing.T) {
	c := Change{Resource: "messages", Key: map[string]any{"id": "7"},
		OldRow: map[string]any{"body": "a \"quoted\" line\n", "note": nil}, NewRow: map[string]any{"body": "héllo"}}
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	// id 7, body and its old text, note, body and its new text.
	want := len("id7") + len("body"+"a \"quoted\" line\n") + len("note") + len("body"+"héllo")
	if c.MinSize() != want || c.MinSize() > len(data) {
		t.Fatalf("MinSize %d, want %d and at most the %d bytes of JSON", c.MinSize(), want, len(data))
	}
}
