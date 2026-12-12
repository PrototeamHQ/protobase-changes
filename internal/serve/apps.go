package serve

import (
	"context"
	"crypto/subtle"
	"errors"
	"maps"
	"net/http"

	"golang.org/x/sync/semaphore"

	"github.com/PrototeamHQ/protobase-changes/internal/destination"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/relay"
)

var (
	// errRemoved ends the consumers of an app the server no longer serves.
	errRemoved = errors.New("the app is no longer served")
	// errRestarted ends the consumers of an app whose stream started anew.
	errRestarted = errors.New("the app's stream restarted")
)

// app is one app the server serves. Its ctx ends, with errRemoved or
// errRestarted as the cause, once a Set no longer serves this feed and hub.
type app struct {
	feed *feed.Feed
	// hub is nil when the app keeps no destinations.
	hub *destination.Hub
	// connections holds the app's open consumers; nil without a connections quota.
	connections *semaphore.Weighted
	// live counts the live queries of the app over every relay connection.
	live *relay.Quota
	ctx  context.Context
	end  context.CancelCauseFunc
}

func newApp(f *feed.Feed, hub *destination.Hub) *app {
	a := &app{feed: f, hub: hub, live: relay.NewQuota(f.App.Live)}
	if quota := f.App.Quotas.Connections; quota != nil {
		a.connections = semaphore.NewWeighted(int64(*quota))
	}
	a.ctx, a.end = context.WithCancelCause(context.Background())
	return a
}

// relayConn is one open relay connection, with the apps its key covered when it opened.
type relayConn struct {
	key     []byte
	covered map[string]*app
	end     context.CancelFunc
}

// Set serves feeds, and the destinations of the apps that have a hub in
// hubs, from now on. An app whose feed and hub stay the same goes on as it
// was, its open consumers included. The open consumers of an app left out,
// or whose feed or hub changed, end; so do the relay connections whose key
// covers other apps than when they opened, and the relay connects again to
// the apps it covers now.
func (s *Server) Set(feeds map[string]*feed.Feed, hubs map[string]*destination.Hub) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.apps
	s.apps = map[string]*app{}
	for name, f := range feeds {
		if a, ok := old[name]; ok && a.feed == f && a.hub == hubs[name] {
			s.apps[name] = a
			continue
		}
		s.apps[name] = newApp(f, hubs[name])
	}
	for name, a := range old {
		switch s.apps[name] {
		case a:
		case nil:
			a.end(errRemoved)
		default:
			a.end(errRestarted)
		}
	}
	for c := range s.relays {
		if !maps.Equal(c.covered, s.coveredLocked(c.key)) {
			c.end()
		}
	}
}

// app returns the app the request's path names.
func (s *Server) app(r *http.Request) (*app, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.apps[r.PathValue(AppParam)]
	return a, ok
}

// within returns r with a context that also ends, with a's cause, once the
// server no longer serves a. done releases what it holds.
func within(r *http.Request, a *app) (_ *http.Request, done func()) {
	ctx, cancel := context.WithCancelCause(r.Context())
	stop := context.AfterFunc(a.ctx, func() { cancel(context.Cause(a.ctx)) })
	return r.WithContext(ctx), func() {
		stop()
		cancel(nil)
	}
}

// ended returns why ctx ended when it ended because its app is no longer
// served as it was, else nil.
func ended(ctx context.Context) error {
	cause := context.Cause(ctx)
	if errors.Is(cause, errRemoved) || errors.Is(cause, errRestarted) {
		return cause
	}
	return nil
}

// openRelay records a relay connection of key under ctx, covering the apps
// that list key among their relay keys, and returns it with a context that
// ends once a Set changes those apps. It returns nil when key covers none.
func (s *Server) openRelay(ctx context.Context, key []byte) (*relayConn, context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	covered := s.coveredLocked(key)
	if len(covered) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithCancel(ctx)
	c := &relayConn{key: key, covered: covered, end: cancel}
	s.relays[c] = struct{}{}
	return c, ctx
}

func (s *Server) closeRelay(c *relayConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.relays, c)
	c.end()
}

// coveredLocked returns the apps that list key among their relay keys.
// Called with mu held.
func (s *Server) coveredLocked(key []byte) map[string]*app {
	covered := map[string]*app{}
	for name, a := range s.apps {
		for _, k := range a.feed.RelayKeys {
			if subtle.ConstantTimeCompare(k, key) == 1 {
				covered[name] = a
			}
		}
	}
	return covered
}
