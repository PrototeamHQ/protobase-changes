package destination

import (
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
)

// sent is a protobase_broadcast message of content.
func sent(content string) change.Message {
	return change.Message{Prefix: broadcastPrefix, Content: []byte(content)}
}

func TestPublicationsOfABroadcast(t *testing.T) {
	r := &Relay{Public: "public:", Private: "private:"}
	entry := &feed.Entry{ID: "tx1", Tx: &change.Transaction{Messages: []change.Message{
		sent(`{"topic": "room:1", "event": "new", "payload": {"n": 1}, "private": true}`),
		{Prefix: "protobase_actor", Content: []byte(`{"topic": "room:1", "event": "new", "payload": {}, "private": true}`)},
		sent(`{"topic": "room:1", "event": "new", "payload": {}}`),
		sent(`{"topic": "room:1", "event": "new", "payload": null, "private": true}`),
		sent(`{"topic": "", "event": "new", "payload": {}, "private": true}`),
		sent(`{"topic": "room:1", "payload": {}, "private": true}`),
		sent(`not json`),
		sent(`{"topic": "lobby", "event": "joined", "payload": [1], "private": false}`),
	}}}

	got := r.publications(entry)
	if len(got) != 2 {
		t.Fatalf("publications %+v, want the first and last message", got)
	}
	first, last := got[0], got[1]
	if first.Channel != "private:room:1" || first.Event != "new" || string(first.Payload) != `{"n": 1}` {
		t.Fatalf("private broadcast %+v", first)
	}
	if last.Channel != "public:lobby" || last.Event != "joined" || string(last.Payload) != `[1]` {
		t.Fatalf("public broadcast %+v", last)
	}
	if first.ID == "" || first.ID == last.ID || r.publications(entry)[0].ID != first.ID {
		t.Fatalf("ids %q and %q, want distinct ones that a replay repeats", first.ID, last.ID)
	}
	if again := r.publications(&feed.Entry{ID: "tx2", Tx: entry.Tx}); again[0].ID == first.ID {
		t.Fatal("another transaction repeated an id")
	}
	other := &Relay{Public: "public:", Private: "room-private:"}
	if elsewhere := other.publications(entry); elsewhere[0].ID == first.ID || elsewhere[1].ID != last.ID {
		t.Fatalf("ids %q and %q on other channels, want only the one on another channel to differ", elsewhere[0].ID, elsewhere[1].ID)
	}
}
