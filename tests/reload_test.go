//go:build integration

package tests

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/PrototeamHQ/protobase-changes/internal/event"
	"github.com/PrototeamHQ/protobase-changes/internal/serve"
)

// TestReloadKeepsOtherAppsStreaming runs the built command and reloads its
// config with SIGHUP to add an app, change it, try an invalid config and
// remove the app, while one stream of another app stays open throughout
// and gets each of its changes, from the same replication connection.
func TestReloadKeepsOtherAppsStreaming(t *testing.T) {
	url := databaseURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	db := connect(t, ctx, url)
	keep := fmt.Sprintf("pcs_test_%d", time.Now().UnixNano())
	setUp(t, ctx, db, keep)
	other := keep + "_other"
	setUp(t, ctx, db, other)

	dir := t.TempDir()
	bin := filepath.Join(dir, "protobase-changes")
	if out, err := osexec.CommandContext(ctx, "go", "build", "-o", bin, "../cmd/protobase-changes").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	keyFile := filepath.Join(dir, "key")
	if err := os.WriteFile(keyFile, []byte(base64.RawURLEncoding.EncodeToString(testKey)), 0o600); err != nil {
		t.Fatal(err)
	}
	listen := freeAddress(t)
	base := "http://" + listen
	app := func(name string, tail int) map[string]any {
		return map[string]any{
			"name": name, "database_url": url, "slot": name, "publication": name,
			"tail_transactions": tail, "issuer": issuer, "key_files": []string{keyFile},
		}
	}
	cfgFile := filepath.Join(dir, "changes.json")
	write := func(apps ...map[string]any) {
		t.Helper()
		data, err := json.Marshal(map[string]any{"listen": listen, "apps": apps})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(cfgFile, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	write(app(keep, 100))
	svc := startService(t, ctx, bin, cfgFile)
	kept := openEvents(t, ctx, base, keep)
	pid := slotPID(t, ctx, db, keep)
	insert := func(table string, id int) {
		exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (%d, 'row')", table, id))
	}
	insert(keep, 1)
	kept.expect(t, 1)

	// Added: the new app streams, the open stream of the other goes on.
	write(app(keep, 100), app(other, 100))
	svc.reload(t, "reloaded the config")
	added := openEvents(t, ctx, base, other)
	insert(other, 10)
	added.expect(t, 10)
	insert(keep, 2)
	kept.expect(t, 2)

	// Changed: the app restarts, so its open stream ends; a new one streams.
	write(app(keep, 100), app(other, 50))
	svc.reload(t, "reloaded the config")
	added.ended(t)
	changed := openEvents(t, ctx, base, other)
	insert(other, 11)
	changed.expect(t, 11)
	insert(keep, 3)
	kept.expect(t, 3)

	// Invalid: the running config stays, every stream goes on.
	if err := os.WriteFile(cfgFile, []byte(`{"listen": "`+listen+`", "apps": []}`), 0o600); err != nil {
		t.Fatal(err)
	}
	svc.reload(t, "the reload failed; the current config keeps running")
	insert(other, 12)
	changed.expect(t, 12)
	insert(keep, 4)
	kept.expect(t, 4)

	// Removed: its stream ends, it is unknown, and its slot stays.
	write(app(keep, 100))
	svc.reload(t, "reloaded the config")
	changed.ended(t)
	if status := eventsStatus(t, ctx, base, other); status != http.StatusNotFound {
		t.Fatalf("the removed app answered %d, want 404", status)
	}
	var slots int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1", other).Scan(&slots); err != nil {
		t.Fatal(err)
	}
	if slots != 1 {
		t.Fatal("removing the app dropped its slot")
	}
	insert(keep, 5)
	kept.expect(t, 5)

	if got := slotPID(t, ctx, db, keep); got != pid {
		t.Fatalf("the kept app's replication connection changed from %d to %d", pid, got)
	}
	svc.stop(t)
}

// freeAddress returns a local address no one listens on right now.
func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func slotPID(t *testing.T, ctx context.Context, db *pgx.Conn, slot string) int {
	t.Helper()
	var pid int
	if err := db.QueryRow(ctx, "SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1 AND active", slot).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	return pid
}

// service is the running command, with the messages it logs.
type service struct {
	cmd  *osexec.Cmd
	logs chan string
}

func startService(t *testing.T, ctx context.Context, bin, cfgFile string) *service {
	t.Helper()
	cmd := osexec.CommandContext(ctx, bin, "--config", cfgFile)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &service{cmd: cmd, logs: make(chan string, 1000)}
	t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	go func() {
		defer close(s.logs)
		lines := bufio.NewScanner(stderr)
		for lines.Scan() {
			var line struct{ Msg string }
			if json.Unmarshal(lines.Bytes(), &line) == nil {
				s.logs <- line.Msg
			}
		}
	}()
	return s
}

// reload sends SIGHUP and waits for the service to log msg, skipping the
// other messages it logs meanwhile.
func (s *service) reload(t *testing.T, msg string) {
	t.Helper()
	if err := s.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	timeout := time.After(30 * time.Second)
	for {
		select {
		case got, ok := <-s.logs:
			if !ok {
				t.Fatalf("the service stopped before logging %q", msg)
			}
			if got == msg {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %q", msg)
		}
	}
}

func (s *service) stop(t *testing.T) {
	t.Helper()
	if err := s.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := s.cmd.Wait(); err != nil {
		t.Fatalf("the service stopped with %v", err)
	}
}

// events is one open server-sent event stream: the ids of the rows its
// transactions insert, closed when the stream ends.
type events chan string

// openEvents opens a stream of table's changes, live from where its app's
// stream reached, waiting while the app's stream has not caught up.
func openEvents(t *testing.T, ctx context.Context, base, table string) events {
	t.Helper()
	tok := sealToken(t, map[string]any{"resource": table})
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+serve.ChangesPath(table, ""), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Accept", "text/event-stream")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			// The service is not listening yet.
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if res.StatusCode == http.StatusServiceUnavailable {
			res.Body.Close()
			time.Sleep(50 * time.Millisecond)
			continue
		}
		if res.StatusCode != http.StatusOK {
			res.Body.Close()
			t.Fatalf("the stream of %s answered %d", table, res.StatusCode)
		}
		out := make(events, 100)
		go func() {
			defer close(out)
			defer res.Body.Close()
			lines := bufio.NewScanner(res.Body)
			for lines.Scan() {
				data, ok := strings.CutPrefix(lines.Text(), "data: ")
				if !ok {
					continue
				}
				var e event.Event
				if json.Unmarshal([]byte(data), &e) != nil || e.Type != event.TransactionType {
					continue
				}
				for _, c := range e.Data.Changes {
					out <- fmt.Sprint(c.NewRow["id"])
				}
			}
		}()
		return out
	}
}

// expect waits for the next row the stream gets, which must be id.
func (e events) expect(t *testing.T, id int) {
	t.Helper()
	select {
	case got, ok := <-e:
		if !ok {
			t.Fatalf("the stream ended before row %d", id)
		}
		if got != fmt.Sprint(id) {
			t.Fatalf("the stream got row %s, want %d", got, id)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for row %d", id)
	}
}

// ended waits for the stream to end, with no row left.
func (e events) ended(t *testing.T) {
	t.Helper()
	select {
	case got, ok := <-e:
		if ok {
			t.Fatalf("the stream got row %s, want it ended", got)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the stream is still open")
	}
}

func eventsStatus(t *testing.T, ctx context.Context, base, table string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+serve.ChangesPath(table, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+sealToken(t, map[string]any{"resource": table}))
	req.Header.Set("Accept", "text/event-stream")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	return res.StatusCode
}
