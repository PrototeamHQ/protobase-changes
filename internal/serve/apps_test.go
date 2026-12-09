package serve

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/cursor"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/keys"
	"github.com/PrototeamHQ/protobase-changes/internal/relay"
	"github.com/PrototeamHQ/protobase-changes/internal/visibility"
)

// readyFeed is a feed of name that takes one open consumer at a time, so a
// test can tell when its consumer is in, and whose relay key is relayKey.
func readyFeed(t *testing.T, name string, relayKey []byte) *feed.Feed {
	t.Helper()
	one := 1
	f, err := feed.New(config.App{Name: name, Issuer: issuer, TailTransactions: 3, Quotas: config.Quotas{Connections: &one}},
		keys.Ring{key}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	f.RelayKeys = keys.Ring{relayKey}
	start, err := visibility.Parse("1:1:")
	if err != nil {
		t.Fatal(err)
	}
	f.Started(start)
	if _, err := f.Resume(cursor.Epoch{SystemID: 1, Timeline: 1}, 100, 100); err != nil {
		t.Fatal(err)
	}
	return f
}

func setServer(t *testing.T, feeds map[string]*feed.Feed) (*Server, string) {
	t.Helper()
	s := New(feeds, nil)
	s.keepalive = time.Minute
	s.pollTimeout = time.Minute
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return s, srv.URL
}

// openPoll starts a long poll of app and returns once the server holds it,
// which the app's quota of one connection tells, with its answer's status.
func openPoll(t *testing.T, base, app string) <-chan int {
	t.Helper()
	tok := seal(t, claims(nil))
	req, err := http.NewRequest(http.MethodGet, base+ChangesPath(app, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	for {
		status := make(chan int, 1)
		go func() {
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				status <- 0
				return
			}
			res.Body.Close()
			status <- res.StatusCode
		}()
		if held(t, base, app, tok, status) {
			return status
		}
	}
}

// held probes app until the poll answering on status holds its connection,
// or answers 429 itself, having come in while a probe held it.
func held(t *testing.T, base, app, tok string, status chan int) bool {
	t.Helper()
	for {
		// An invalid cursor fails right after the quota is taken, so the
		// probe never holds the connection for long.
		res := get(t, base+ChangesPath(app, "x"), tok, nil)
		res.Body.Close()
		if res.StatusCode == http.StatusTooManyRequests {
			return true
		}
		select {
		case code := <-status:
			if code != http.StatusTooManyRequests {
				t.Fatalf("the long poll answered %d before the test changed anything", code)
			}
			return false
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func answer(t *testing.T, status <-chan int) int {
	t.Helper()
	select {
	case code := <-status:
		return code
	case <-time.After(5 * time.Second):
		t.Fatal("the long poll is still open")
		return 0
	}
}

func TestSetEndsTheConsumersOfARemovedApp(t *testing.T) {
	shop := readyFeed(t, "shop", relayKey)
	s, base := setServer(t, map[string]*feed.Feed{"shop": shop})
	polled := openPoll(t, base, "shop")

	s.Set(nil, nil)
	if code := answer(t, polled); code != http.StatusNotFound {
		t.Fatalf("the open long poll got %d, want 404", code)
	}
	res := get(t, base+ChangesPath("shop", ""), seal(t, claims(nil)), nil)
	res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("a new request got %d, want 404", res.StatusCode)
	}
}

func TestSetEndsTheConsumersOfARestartedApp(t *testing.T) {
	shop := readyFeed(t, "shop", relayKey)
	s, base := setServer(t, map[string]*feed.Feed{"shop": shop})
	polled := openPoll(t, base, "shop")

	s.Set(map[string]*feed.Feed{"shop": readyFeed(t, "shop", relayKey)}, nil)
	if code := answer(t, polled); code != http.StatusServiceUnavailable {
		t.Fatalf("the open long poll got %d, want 503", code)
	}
}

func TestSetClosesTheWebSocketsOfAnAppItChanges(t *testing.T) {
	for name, want := range map[string]websocket.StatusCode{"removed": websocket.StatusGoingAway, "restarted": websocket.StatusServiceRestart} {
		t.Run(name, func(t *testing.T) {
			s, base := setServer(t, map[string]*feed.Feed{"shop": readyFeed(t, "shop", relayKey)})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			header := http.Header{"Authorization": {"Bearer " + seal(t, claims(nil))}}
			c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+ChangesPath("shop", ""),
				&websocket.DialOptions{HTTPHeader: header, Subprotocols: []string{Subprotocol}})
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseNow()

			next := map[string]*feed.Feed{}
			if name == "restarted" {
				next["shop"] = readyFeed(t, "shop", relayKey)
			}
			s.Set(next, nil)
			if _, _, err := c.Read(ctx); websocket.CloseStatus(err) != want {
				t.Fatalf("read %v, want close status %d", err, want)
			}
		})
	}
}

func TestSetKeepsTheConsumersOfAnUnchangedApp(t *testing.T) {
	shop := readyFeed(t, "shop", relayKey)
	s, base := setServer(t, map[string]*feed.Feed{"shop": shop})
	polled := openPoll(t, base, "shop")

	s.Set(map[string]*feed.Feed{"shop": shop, "blog": readyFeed(t, "blog", relayKey)}, nil)
	fixture{feed: shop}.insert(200)
	if code := answer(t, polled); code != http.StatusOK {
		t.Fatalf("the open long poll got %d, want the change", code)
	}
}

func TestSetClosesOnlyTheRelayConnectionsWhoseAppsChange(t *testing.T) {
	otherKey := bytes.Repeat([]byte{4}, keys.Size)
	shop, blog := readyFeed(t, "shop", relayKey), readyFeed(t, "blog", otherKey)
	s, base := setServer(t, map[string]*feed.Feed{"shop": shop, "blog": blog})
	url := "ws" + strings.TrimPrefix(base, "http") + RelayPath
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	changed, _, err := dialRelay(ctx, url, relayKey)
	if err != nil {
		t.Fatal(err)
	}
	defer changed.CloseNow()
	kept, _, err := dialRelay(ctx, url, otherKey)
	if err != nil {
		t.Fatal(err)
	}
	defer kept.CloseNow()

	// docs is another app of the first relay key: its connection must reconnect to serve it.
	s.Set(map[string]*feed.Feed{"shop": shop, "blog": blog, "docs": readyFeed(t, "docs", relayKey)}, nil)
	// The connection drops as it does when the service stops; the relay connects again.
	if _, _, err := changed.Read(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("the connection whose key covers docs too read %v, want it closed", err)
	}
	msg, err := json.Marshal(map[string]any{"type": "register", "app": "docs", "id": "r1", "anonymous": true,
		"snapshot": "1:1:", "subs": []map[string]any{{"resource": "messages"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := kept.Write(ctx, websocket.MessageText, msg); err != nil {
		t.Fatal(err)
	}
	_, data, err := kept.Read(ctx)
	var n relay.Notice
	if errors.Join(err, json.Unmarshal(data, &n)) != nil || n.Type != relay.RefusedType {
		t.Fatalf("the other connection read %s %v, want it still open and refusing docs", data, err)
	}
}
