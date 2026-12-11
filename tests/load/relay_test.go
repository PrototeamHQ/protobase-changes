//go:build load

package load

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// relayReadLimit is what the relay reads of one message from the service:
// past it the relay drops the connection, as this client does.
const relayReadLimit = 32 << 20

// relayClient is the relay's end of its one connection: it registers the
// pages of both apps and counts what the service sends.
type relayClient struct {
	t *testing.T
	c *websocket.Conn
	// onQuiet is called with the key id of each change the quiet app is sent.
	onQuiet func(id string, at time.Time)
	// onGap is called with each app's registration that gets gap.
	onGap func(app, id string)
	// ended is closed once the connection ends.
	ended chan struct{}

	mu     sync.Mutex
	counts map[string]int
	bytes  map[string]int64
	// reasons holds one refusal reason for each kind.
	reasons map[string]string
}

// notice is a notice of the service, or the attributes of an event.
type notice struct {
	Type   string `json:"type"`
	App    string `json:"app"`
	ID     string `json:"id"`
	Reason string `json:"reason"`
}

func dialRelay(t *testing.T, ctx context.Context, s *service, onQuiet func(string, time.Time), onGap func(app, id string)) *relayClient {
	t.Helper()
	header := http.Header{"Authorization": {"Bearer " + s.relayKey}}
	var c *websocket.Conn
	for {
		var err error
		c, _, err = websocket.Dial(ctx, "ws://"+s.addr+"/relay", &websocket.DialOptions{HTTPHeader: header, Subprotocols: []string{"protobase-relay.json"}})
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("dial the relay connection: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	c.SetReadLimit(relayReadLimit)
	r := &relayClient{t: t, c: c, onQuiet: onQuiet, onGap: onGap, ended: make(chan struct{}),
		counts: map[string]int{}, bytes: map[string]int64{}, reasons: map[string]string{}}
	go r.read(ctx)
	t.Cleanup(func() { c.CloseNow() })
	return r
}

func (r *relayClient) read(ctx context.Context) {
	defer close(r.ended)
	for {
		_, data, err := r.c.Read(ctx)
		if err != nil {
			if ctx.Err() == nil {
				r.t.Errorf("the relay connection ended: %v", err)
			}
			return
		}
		at := time.Now()
		var n notice
		head := data[:min(len(data), 512)]
		if bytes.Contains(head, []byte(`"type":"protobase.changes.transaction"`)) {
			app := "noisy"
			if bytes.Contains(head, []byte(`"app":"quiet"`)) {
				app = "quiet"
				r.quiet(data, at)
			}
			r.count(app+" event", int64(len(data)))
			continue
		}
		if err := json.Unmarshal(data, &n); err != nil {
			r.t.Errorf("unreadable message: %v", err)
			return
		}
		kind := n.App + " " + n.Type
		if n.Type == "refused" {
			kind += ": " + strings.SplitN(n.Reason, ":", 2)[0]
			r.mu.Lock()
			r.reasons[kind] = n.Reason
			r.mu.Unlock()
		}
		r.count(kind, int64(len(data)))
		if n.Type == "gap" {
			r.onGap(n.App, n.ID)
		}
	}
}

// quiet reports each change of a quiet app's event.
func (r *relayClient) quiet(data []byte, at time.Time) {
	var e struct {
		Data struct {
			Registrations []struct {
				Changes []struct {
					Key map[string]any `json:"key"`
				} `json:"changes"`
			} `json:"registrations"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &e); err != nil {
		r.t.Errorf("unreadable quiet event: %v", err)
		return
	}
	for _, entry := range e.Data.Registrations {
		for _, c := range entry.Changes {
			r.onQuiet(fmt.Sprint(c.Key["id"]), at)
		}
	}
}

func (r *relayClient) count(kind string, n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts[kind]++
	r.bytes[kind] += n
}

// take returns the counts and bytes since the last call, and starts anew.
func (r *relayClient) take() (counts map[string]int, sizes map[string]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts, sizes = r.counts, r.bytes
	r.counts, r.bytes = map[string]int{}, map[string]int64{}
	return counts, sizes
}

func (r *relayClient) send(ctx context.Context, msg map[string]any) {
	data, err := json.Marshal(msg)
	if err != nil {
		r.t.Fatal(err)
	}
	if err := r.c.Write(ctx, websocket.MessageText, data); err != nil && ctx.Err() == nil {
		r.t.Errorf("write to the service: %v", err)
	}
}

// register registers page id of app with subs, from snapshot.
func (r *relayClient) register(ctx context.Context, app, id, snapshot string, fields []string, subs ...map[string]any) {
	r.send(ctx, map[string]any{"type": "register", "app": app, "id": id, "anonymous": true,
		"subs": subs, "fields": fields, "snapshot": snapshot})
}

func (r *relayClient) unregister(ctx context.Context, app, id string) {
	r.send(ctx, map[string]any{"type": "unregister", "app": app, "id": id})
}

// eq is the where of a column that equals a value.
func eq(column string, value any) map[string]any { return map[string]any{"eq": []any{column, value}} }

func and(conditions ...map[string]any) map[string]any { return map[string]any{"and": conditions} }

func sub(resource string, where map[string]any) map[string]any {
	return map[string]any{"resource": resource, "where": where}
}
