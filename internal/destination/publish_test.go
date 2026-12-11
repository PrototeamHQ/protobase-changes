package destination

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
)

// fakeRelay records each publish it gets and answers with the status of
// answer, after checking the key and the content type.
type fakeRelay struct {
	server *httptest.Server
	answer func(p publication) int
	mu     sync.Mutex
	got    []publication
}

func newFakeRelay(t *testing.T, answer func(p publication) int) *fakeRelay {
	fr := &fakeRelay{answer: answer}
	fr.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer the relay key" || r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("headers %v", r.Header)
		}
		body, _ := io.ReadAll(r.Body)
		var p publication
		if err := json.Unmarshal(body, &p); err != nil {
			t.Errorf("body %s: %v", body, err)
		}
		fr.mu.Lock()
		fr.got = append(fr.got, p)
		fr.mu.Unlock()
		w.WriteHeader(fr.answer(p))
		io.WriteString(w, `{"sockets":1}`)
	}))
	t.Cleanup(fr.server.Close)
	return fr
}

func (fr *fakeRelay) publications() []publication {
	fr.mu.Lock()
	defer fr.mu.Unlock()
	return append([]publication(nil), fr.got...)
}

func published(fr *fakeRelay, n int) func() bool {
	return func() bool { return len(fr.publications()) >= n }
}

func accepted(publication) int { return http.StatusOK }

// broadcasts commits a transaction of the given messages.
func broadcasts(f *feed.Feed, lsn pglogrepl.LSN, messages ...change.Message) {
	f.Append(&change.Transaction{CommitLSN: lsn, EndLSN: lsn + 8, CommitTime: now, Messages: messages})
}

// broadcastOf is the message of one broadcast.
func broadcastOf(topic, event, payload string, private bool) change.Message {
	return sent(fmt.Sprintf(`{"topic": %q, "event": %q, "payload": %s, "private": %t}`, topic, event, payload, private))
}

func TestPublishesTheDatabasesBroadcasts(t *testing.T) {
	f := newFeed(t, 100)
	fr := newFakeRelay(t, accepted)
	store := newMemStore()
	startHub(t, f, store, setToken(t, now.Unix(), relayDestination(fr.server.URL)), "")
	started(t, store, "broadcasts")

	order(f, 110, "1", "", "open")
	broadcasts(f, 120, broadcastOf("room:1", "new", `{"n":1}`, true), broadcastOf("lobby", "joined", `{"n":2}`, false))
	eventually(t, "the cursor past 120", func() bool { s, _ := store.state("broadcasts"); return s.Position.LSN == 120 })

	got := fr.publications()
	if len(got) != 2 || got[0].Channel != "private:room:1" || string(got[0].Payload) != `{"n":1}` ||
		got[1].Channel != "public:lobby" || got[1].Event != "joined" {
		t.Fatalf("published %+v, want the two broadcasts in order", got)
	}
}

func TestRetriesPublicationsUnderTheirIDs(t *testing.T) {
	f := newFeed(t, 100)
	var failed atomic.Bool
	fr := newFakeRelay(t, func(p publication) int {
		if p.Event == "second" && !failed.Swap(true) {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	store := newMemStore()
	startHub(t, f, store, setToken(t, now.Unix(), relayDestination(fr.server.URL)), "")
	started(t, store, "broadcasts")

	broadcasts(f, 120, broadcastOf("room:1", "first", `{}`, true), broadcastOf("room:1", "second", `{}`, true))
	eventually(t, "the cursor past 120", func() bool { s, _ := store.state("broadcasts"); return s.Position.LSN == 120 && s.Batch == nil })

	got := fr.publications()
	if len(got) != 4 || got[2].ID != got[0].ID || got[3].ID != got[1].ID || got[0].ID == got[1].ID {
		t.Fatalf("published %+v, want both again under the same ids", got)
	}
}

func TestSkipsAPublicationTheRelayRefuses(t *testing.T) {
	f := newFeed(t, 100)
	fr := newFakeRelay(t, func(p publication) int {
		switch p.Event {
		case "presence":
			return http.StatusBadRequest
		case "large":
			return http.StatusRequestEntityTooLarge
		}
		return http.StatusOK
	})
	store := newMemStore()
	startHub(t, f, store, setToken(t, now.Unix(), relayDestination(fr.server.URL)), "")
	started(t, store, "broadcasts")

	broadcasts(f, 120, broadcastOf("room:1", "presence", `{}`, true), broadcastOf("room:1", "large", `{}`, true))
	broadcasts(f, 130, broadcastOf("room:1", "new", `{}`, true))
	eventually(t, "the cursor past 130", func() bool { s, _ := store.state("broadcasts"); return s.Position.LSN == 130 })
	if got := fr.publications(); len(got) != 3 || got[2].Event != "new" {
		t.Fatalf("published %+v, want each once", got)
	}
}

func TestAFailingRelayDeadLettersItsPublications(t *testing.T) {
	f := newFeed(t, 100)
	fr := newFakeRelay(t, func(publication) int { return http.StatusUnauthorized })
	d := relayDestination(fr.server.URL)
	d["retry"] = map[string]any{"tries": 2, "at_limit": "dead_letter"}
	store := newMemStore()
	startHub(t, f, store, setToken(t, now.Unix(), d), "")
	started(t, store, "broadcasts")

	broadcasts(f, 120, broadcastOf("room:1", "new", `{"n":1}`, true))
	eventually(t, "the cursor past 120", func() bool { s, _ := store.state("broadcasts"); return s.Position.LSN == 120 })
	store.mu.Lock()
	letters := append([]Letter(nil), store.letters...)
	store.mu.Unlock()
	if len(letters) != 1 || letters[0].Error != "the relay answered 401" || letters[0].Tried != 2 {
		t.Fatalf("dead letters %+v", letters)
	}
	var kept []publication
	if err := json.Unmarshal(letters[0].Events, &kept); err != nil || len(kept) != 1 || kept[0].Channel != "private:room:1" {
		t.Fatalf("dead letter holds %s: %v", letters[0].Events, err)
	}
}
