package serve

import (
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/coder/websocket"
	"golang.org/x/sync/semaphore"

	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/keys"
	"github.com/PrototeamHQ/protobase-changes/internal/relay"
)

// relay serves the relay's connection, for the apps its key covers. A
// request whose key covers no app is refused before the handshake. The
// connection counts as one of each covered app's connections, and ends once
// the apps its key covers change.
func (s *Server) relay(w http.ResponseWriter, r *http.Request) {
	var conn *relayConn
	ctx := r.Context()
	if key, ok := bearerKey(r); ok {
		conn, ctx = s.openRelay(ctx, key)
	}
	if conn == nil {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "invalid relay key", http.StatusUnauthorized)
		return
	}
	defer s.closeRelay(conn)
	release, ok := acquireAll(conn.covered)
	if !ok {
		fail(w, errTooManyConnections)
		return
	}
	defer release()
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{relay.Subprotocol}})
	if err != nil {
		// Accept answered the handshake already.
		return
	}
	defer c.CloseNow()
	feeds := map[string]*feed.Feed{}
	for name, a := range conn.covered {
		feeds[name] = a.feed
	}
	relay.Serve(ctx, c, feeds, s.now)
}

// bearerKey returns the request's bearer key.
func bearerKey(r *http.Request) ([]byte, bool) {
	scheme, raw, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return nil, false
	}
	key, err := keys.Parse([]byte(raw))
	return key, err == nil
}

// acquireAll takes a connection of each app that has a quota. ok is false,
// and nothing is taken, when one of them has none left.
func acquireAll(apps map[string]*app) (release func(), ok bool) {
	var taken []*semaphore.Weighted
	release = func() {
		for _, open := range taken {
			open.Release(1)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(apps)) {
		open := apps[name].connections
		if open == nil {
			continue
		}
		if !open.TryAcquire(1) {
			release()
			return nil, false
		}
		taken = append(taken, open)
	}
	return release, true
}
