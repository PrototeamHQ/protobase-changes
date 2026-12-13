//go:build integration

package tests

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"

	"github.com/PrototeamHQ/protobase-changes/internal/serve"
)

// sleepyApp is an app the built command follows in a database of its own,
// which the test can take away and give back, with a relay connected to it
// and a live query of its table registered.
type sleepyApp struct {
	t       *testing.T
	name    string
	url     string
	admin   *pgx.Conn
	db      *pgx.Conn
	svc     *service
	base    string
	write   func(sleeping bool)
	frames  chan received
	relayWS *websocket.Conn
}

func newSleepyApp(t *testing.T, ctx context.Context) *sleepyApp {
	t.Helper()
	admin := connect(t, ctx, databaseURL(t))
	name := fmt.Sprintf("pcs_test_%d", time.Now().UnixNano())
	exec(t, ctx, admin, "CREATE DATABASE "+name)
	// Through the server's own database, as the app's may be away.
	t.Cleanup(func() {
		ctx := context.Background()
		waitInactive(t, ctx, admin, name)
		exec(t, ctx, admin, fmt.Sprintf("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'", name))
		exec(t, ctx, admin, "DROP DATABASE "+name+" WITH (FORCE)")
	})
	url := inDatabase(t, databaseURL(t), name)
	a := &sleepyApp{t: t, name: name, url: url, admin: admin, db: connect(t, ctx, url)}
	migrateApp(t, ctx, a.db)
	exec(t, ctx, a.db, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, body text)", name))
	exec(t, ctx, a.db, fmt.Sprintf("CREATE PUBLICATION %s FOR ALL TABLES", name))

	dir := t.TempDir()
	bin := filepath.Join(dir, "protobase-changes")
	if out, err := osexec.CommandContext(ctx, "go", "build", "-o", bin, "../cmd/protobase-changes").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	keyFile, relayKeyFile := filepath.Join(dir, "key"), filepath.Join(dir, "relay.key")
	for file, key := range map[string][]byte{keyFile: testKey, relayKeyFile: testRelayKey} {
		if err := os.WriteFile(file, []byte(base64.RawURLEncoding.EncodeToString(key)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	listen := freeAddress(t)
	cfgFile := filepath.Join(dir, "changes.json")
	a.write = func(sleeping bool) {
		t.Helper()
		// The app's store is its own database, as on a platform whose
		// databases sleep, so its destinations reach it too.
		app := map[string]any{
			"name": "shop", "database_url": url, "slot": name, "publication": name,
			"tail_transactions": 100, "issuer": issuer, "key_files": []string{keyFile},
			"relay_key_files": []string{relayKeyFile}, "store": map[string]any{"kind": "postgres", "url": url},
			"sleeping": sleeping,
		}
		data, err := json.Marshal(map[string]any{"listen": listen, "apps": []any{app}})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgFile, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	a.write(false)
	if out, err := osexec.CommandContext(ctx, bin, "--config", cfgFile, "--migrate").CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}
	a.svc = startService(t, ctx, bin, cfgFile)
	a.base = "http://" + listen
	a.connectRelay(ctx, a.base)

	// A page reads once the stream started, which makes the slot active.
	waitActive(t, ctx, name)
	a.send(ctx, registerMsg("r1", name, map[string]any{"snapshot": snapshot(t, ctx, a.db)}))
	a.insert(ctx, 1, "before")
	expectBodies(t, a.next(ctx, 30*time.Second), "r1:before")
	return a
}

// connectRelay connects a relay to the service once it listens, reading
// every frame it gets into frames until the connection ends.
func (a *sleepyApp) connectRelay(ctx context.Context, base string) {
	a.t.Helper()
	header := http.Header{"Authorization": {"Bearer " + base64.RawURLEncoding.EncodeToString(testRelayKey)}}
	for {
		c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+serve.RelayPath, &websocket.DialOptions{HTTPHeader: header})
		if err == nil {
			a.relayWS = c
			break
		}
		select {
		case <-ctx.Done():
			a.t.Fatalf("connect the relay: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	a.t.Cleanup(func() { a.relayWS.CloseNow() })
	a.frames = make(chan received, 100)
	go func() {
		defer close(a.frames)
		for {
			_, data, err := a.relayWS.Read(ctx)
			if err != nil {
				return
			}
			var m received
			if json.Unmarshal(data, &m) == nil {
				a.frames <- m
			}
		}
	}()
}

func (a *sleepyApp) send(ctx context.Context, msg map[string]any) {
	a.t.Helper()
	data, err := json.Marshal(msg)
	if err != nil {
		a.t.Fatal(err)
	}
	if err := a.relayWS.Write(ctx, websocket.MessageText, data); err != nil {
		a.t.Fatal(err)
	}
}

// next waits up to within for the next frame the relay gets.
func (a *sleepyApp) next(ctx context.Context, within time.Duration) received {
	a.t.Helper()
	select {
	case m, ok := <-a.frames:
		if !ok {
			a.t.Fatal("the relay's connection closed")
		}
		return m
	case <-time.After(within):
		a.t.Fatalf("the relay got nothing within %v", within)
	case <-ctx.Done():
		a.t.Fatal("timed out")
	}
	return received{}
}

// quiet checks that the relay gets nothing, and its connection stays open, for d.
func (a *sleepyApp) quiet(d time.Duration) {
	a.t.Helper()
	select {
	case m, ok := <-a.frames:
		if !ok {
			a.t.Fatal("the relay's connection closed")
		}
		a.t.Fatalf("the relay got %+v, want nothing", m)
	case <-time.After(d):
	}
}

func (a *sleepyApp) insert(ctx context.Context, id int, body string) {
	a.t.Helper()
	exec(a.t, ctx, a.db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (%d, '%s')", a.name, id, body))
}

// takeAway makes the app's database refuse every connection and ends the
// ones it has, the replication connection included, as Postgres does when
// it shuts down: the service then cannot reach it at all.
// putDestinations puts a set with no destinations, issued at iat, and
// returns the status it got.
func (a *sleepyApp) putDestinations(ctx context.Context, iat int64) int {
	a.t.Helper()
	set := seal(a.t, map[string]any{"iss": issuer, "iat": iat, "destinations": []map[string]any{}})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, a.base+serve.DestinationsPath("shop"), strings.NewReader(set))
	if err != nil {
		a.t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		a.t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func (a *sleepyApp) takeAway(ctx context.Context) {
	a.t.Helper()
	exec(a.t, ctx, a.admin, "ALTER DATABASE "+a.name+" ALLOW_CONNECTIONS false")
	exec(a.t, ctx, a.admin, fmt.Sprintf("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '%s' AND pid <> pg_backend_pid()", a.name))
}

// giveBack lets the app's database take connections again.
func (a *sleepyApp) giveBack(ctx context.Context) {
	a.t.Helper()
	exec(a.t, ctx, a.admin, "ALTER DATABASE "+a.name+" ALLOW_CONNECTIONS true")
	a.db = connect(a.t, ctx, a.url)
}

// logged returns the messages the service logged so far, without waiting.
func (s *service) logged() []string {
	var out []string
	for {
		select {
		case msg, ok := <-s.logs:
			if !ok {
				return out
			}
			out = append(out, msg)
		default:
			return out
		}
	}
}

// TestSleepAndWakeKeepTheLiveQuery runs the built command, says the app's
// database sleeps, takes the database away, and gives it back with a wake.
// Meanwhile the service tries nothing and logs nothing, and the relay's
// connection and live query stay as they are. On the wake the service reads
// again at once, so the change written while it slept reaches the live
// query without a wait.
func TestSleepAndWakeKeepTheLiveQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	a := newSleepyApp(t, ctx)

	a.write(true)
	a.svc.reload(t, "reloaded the config")
	waitInactive(t, ctx, a.admin, a.name)
	a.takeAway(ctx)
	// Past the waits after the first two failures, when a reader that
	// failed would have tried again twice.
	a.quiet(3500 * time.Millisecond)
	// Its destinations, kept in the database, wait for the wake.
	if got := a.putDestinations(ctx, time.Now().Unix()); got != http.StatusServiceUnavailable {
		t.Fatalf("put destinations while sleeping: %d, want 503", got)
	}
	if got := a.svc.logged(); len(got) != 0 {
		t.Fatalf("the sleeping app logged %q, want nothing", got)
	}

	// The database wakes first, as on a login, and a change commits before
	// the service hears of it.
	a.giveBack(ctx)
	a.insert(ctx, 2, "while asleep")
	a.write(false)
	woke := time.Now()
	a.svc.reload(t, "reloaded the config")
	expectBodies(t, a.next(ctx, 30*time.Second), "r1:while asleep")
	if waited := time.Since(woke); waited >= time.Second {
		t.Fatalf("the change reached the live query %v after the wake, want at once", waited)
	}
	a.insert(ctx, 3, "awake")
	expectBodies(t, a.next(ctx, 30*time.Second), "r1:awake")
	if got := a.putDestinations(ctx, time.Now().Unix()+1); got != http.StatusNoContent {
		t.Fatalf("put destinations once awake: %d, want 204", got)
	}
	for _, msg := range a.svc.logged() {
		if msg != "reloaded the config" {
			t.Fatalf("the wake logged %q", msg)
		}
	}
	a.svc.stop(t)
}

// TestAnOutageKeepsTheLiveQuery runs the built command and takes the app's
// database away without a word. The service tries again with a wait, and
// the relay's connection and live query stay as they are, hearing nothing,
// until the database is back and the change written then reaches them.
func TestAnOutageKeepsTheLiveQuery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	a := newSleepyApp(t, ctx)

	a.takeAway(ctx)
	waitLogged(t, ctx, a.svc, "the change stream stopped; reading again after a wait")
	a.quiet(2 * time.Second)

	a.giveBack(ctx)
	a.insert(ctx, 2, "after the outage")
	expectBodies(t, a.next(ctx, 30*time.Second), "r1:after the outage")
	a.insert(ctx, 3, "again")
	expectBodies(t, a.next(ctx, 30*time.Second), "r1:again")
	a.svc.stop(t)
}

// waitLogged waits for the service to log msg, skipping the other messages
// it logs meanwhile.
func waitLogged(t *testing.T, ctx context.Context, s *service, msg string) {
	t.Helper()
	for {
		select {
		case got, ok := <-s.logs:
			if !ok {
				t.Fatalf("the service stopped before logging %q", msg)
			}
			if got == msg {
				return
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %q", msg)
		}
	}
}
