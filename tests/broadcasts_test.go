//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/destination"
	"github.com/PrototeamHQ/protobase-changes/internal/reader"
)

// relayKey is the app's API key at the fake relay.
const relayKey = "the broadcast test's relay key"

// relayPublish is a published message, as the relay's publish command takes it.
type relayPublish struct {
	ID      string          `json:"id"`
	Channel string          `json:"channel"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

// fakeRelay records every publish that carries the app's key.
type fakeRelay struct {
	mu  sync.Mutex
	got []relayPublish
}

func (r *fakeRelay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Header.Get("Authorization") != "Bearer "+relayKey {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	body, _ := io.ReadAll(req.Body)
	var p relayPublish
	if json.Unmarshal(body, &p) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	r.got = append(r.got, p)
	r.mu.Unlock()
	w.Write([]byte(`{"sockets":1}`))
}

func (r *fakeRelay) published() []relayPublish {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]relayPublish(nil), r.got...)
}

// broadcastSQL makes realtime.send() and realtime.broadcast_changes() as a
// database that broadcasts has them: each broadcast is a protobase_broadcast
// message of its transaction, and realtime.messages, which only holds the
// policies of private channels, gets no row.
const broadcastSQL = `
CREATE SCHEMA realtime;
CREATE TABLE realtime.messages (
  topic text NOT NULL, extension text NOT NULL, payload jsonb, event text, private boolean,
  inserted_at timestamp NOT NULL DEFAULT now(), id uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY
);
CREATE FUNCTION realtime.send(payload jsonb, event text, topic text, private boolean DEFAULT true) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_logical_emit_message(true, 'protobase_broadcast',
    jsonb_build_object('topic', topic, 'event', event, 'payload', payload, 'private', private)::text);
END $$;
CREATE FUNCTION realtime.broadcast_changes(topic_name text, event_name text, operation text, table_name text,
  table_schema text, new record, old record, level text DEFAULT 'ROW') RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM realtime.send(jsonb_build_object('old_record', old, 'record', new, 'operation', operation,
    'table', table_name, 'schema', table_schema), event_name, topic_name);
END $$;
CREATE FUNCTION realtime.broadcast_row() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM realtime.broadcast_changes('table:' || TG_TABLE_NAME, TG_OP, TG_OP, TG_TABLE_NAME, TG_TABLE_SCHEMA, NEW, OLD);
  RETURN NULL;
END $$;`

// TestPublishesTheDatabasesBroadcasts follows a real database into a relay
// destination: the broadcasts of committed transactions, sent with
// realtime.send() or from a trigger with realtime.broadcast_changes(), reach
// the relay on the public or private channel of their topic, in commit
// order, a rolled back one does not, and realtime.messages stays empty.
func TestPublishesTheDatabasesBroadcasts(t *testing.T) {
	url := databaseURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := connect(t, ctx, url)
	name := fmt.Sprintf("pcs_test_%d", time.Now().UnixNano())
	exec(t, ctx, db, "DROP SCHEMA IF EXISTS realtime CASCADE")
	exec(t, ctx, db, broadcastSQL)
	t.Cleanup(func() { exec(t, context.Background(), db, "DROP SCHEMA realtime CASCADE") })
	setUp(t, ctx, db, name)
	exec(t, ctx, db, fmt.Sprintf("CREATE TRIGGER broadcast AFTER INSERT ON %s FOR EACH ROW EXECUTE FUNCTION realtime.broadcast_row()", name))
	s := postgresStore(t, ctx, db, url)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}

	app := config.App{Name: "shop", DatabaseURL: url, Slot: name, Publication: name, TailTransactions: 100, Issuer: issuer}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	f := newFeed(t, app)
	stop := start(t, ctx, reader.New(app, f, log, nil))
	defer stop()
	hub := destination.NewHub(f, s, &destination.Sender{Client: http.DefaultClient, Now: time.Now}, log)
	hubCtx, stopHub := context.WithCancel(ctx)
	hubDone := make(chan error, 1)
	go func() { hubDone <- hub.Run(hubCtx) }()
	defer func() {
		stopHub()
		if err := <-hubDone; !errors.Is(err, context.Canceled) {
			t.Errorf("hub stopped: %v", err)
		}
	}()

	relay := &fakeRelay{}
	relaySrv := httptest.NewServer(relay)
	defer relaySrv.Close()
	set := seal(t, map[string]any{"iss": issuer, "iat": time.Now().Unix(), "destinations": []map[string]any{
		{"name": "broadcasts", "relay": map[string]any{"url": relaySrv.URL + "/apps/shop/publish", "key": relayKey,
			"prefixes": map[string]any{"public": "public:", "private": "private:"}},
			"retry": map[string]any{"at_limit": "dead_letter"}},
	}})
	select {
	case <-hub.Ready():
	case <-ctx.Done():
		t.Fatal("timed out waiting for the hub to load")
	}
	if err := hub.Put(ctx, set); err != nil {
		t.Fatal(err)
	}
	waitStates(t, ctx, db, 1)

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, ctx, tx, `SELECT realtime.send('{"text": "rolled back"}', 'new', 'room:1')`)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	exec(t, ctx, db, `BEGIN;
		SELECT realtime.send('{"text": "hi"}', 'new', 'room:1');
		SELECT realtime.send('{"user": "u1"}', 'joined', 'lobby', false);
		COMMIT`)
	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'one')", name))
	waitFor(t, ctx, f, func() bool { return len(relay.published()) >= 3 })
	time.Sleep(300 * time.Millisecond)

	got := relay.published()
	want := []relayPublish{
		{Channel: "private:room:1", Event: "new", Payload: json.RawMessage(`{"text":"hi"}`)},
		{Channel: "public:lobby", Event: "joined", Payload: json.RawMessage(`{"user":"u1"}`)},
		{Channel: "private:table:" + name, Event: "INSERT"},
	}
	if len(got) != len(want) {
		t.Fatalf("published %+v, want %+v", got, want)
	}
	for i, w := range want {
		g := got[i]
		if g.ID == "" || g.Channel != w.Channel || g.Event != w.Event || (w.Payload != nil && string(g.Payload) != string(w.Payload)) {
			t.Fatalf("publish %d: %+v, want %+v", i, g, w)
		}
	}
	var change struct {
		Record    map[string]any `json:"record"`
		OldRecord map[string]any `json:"old_record"`
		Operation string         `json:"operation"`
		Table     string         `json:"table"`
	}
	if err := json.Unmarshal(got[2].Payload, &change); err != nil || change.Record["body"] != "one" ||
		change.OldRecord != nil || change.Operation != "INSERT" || change.Table != name {
		t.Fatalf("the trigger's broadcast %s: %v", got[2].Payload, err)
	}
	var rows int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM realtime.messages").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("realtime.messages holds %d rows: %v", rows, err)
	}
}
