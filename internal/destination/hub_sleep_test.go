package destination

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestASleepingHubTakesNoPutOrResume(t *testing.T) {
	f := newFeed(t, 100)
	rc := newReceiver(t, ok)
	store := newMemStore()
	kept := setToken(t, now.Unix(), hook(rc.server.URL))
	h := startHub(t, f, store, kept, "")
	started(t, store, "orders-hook")
	ctx := context.Background()

	h.SetSleeping(true)
	if err := h.Put(ctx, setToken(t, now.Unix()+1)); !errors.Is(err, ErrSleeping) {
		t.Fatalf("put while sleeping: %v, want ErrSleeping", err)
	}
	if err := h.Resume("orders-hook"); !errors.Is(err, ErrSleeping) {
		t.Fatalf("resume while sleeping: %v, want ErrSleeping", err)
	}
	store.mu.Lock()
	raw := store.raw["shop"]
	store.mu.Unlock()
	if raw != kept {
		t.Fatal("a put while sleeping reached the store")
	}
	if _, ok := store.state("orders-hook"); !ok {
		t.Fatal("a put while sleeping deleted a state")
	}

	h.SetSleeping(false)
	if err := h.Put(ctx, setToken(t, now.Unix()+1)); err != nil {
		t.Fatalf("put once awake: %v", err)
	}
	if _, ok := store.state("orders-hook"); ok {
		t.Fatal("a put once awake kept the removed destination's state")
	}
}

func TestAStopMidAnswerIsNoFailedTry(t *testing.T) {
	f := newFeed(t, 100)
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) > 1 {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	d := hook(server.URL)
	d["retry"] = map[string]any{"tries": 1, "at_limit": "pause"}
	store := newMemStore()
	// answering closes once the sender has the headers and reads the body.
	answering := make(chan struct{})
	client := &http.Client{Transport: headersThen(http.DefaultTransport, answering)}
	h := NewHub(f, store, &Sender{Client: client, Now: time.Now}, quiet)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	eventually(t, "the hub to load", h.isLoaded)
	if err := h.Put(ctx, setToken(t, now.Unix(), d)); err != nil {
		t.Fatal(err)
	}
	started(t, store, "orders-hook")

	order(f, 120, "1", "", "open")
	<-answering
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("run ended with %v", err)
	}
	if s, _ := store.state("orders-hook"); s.Status == Paused || s.Batch != nil {
		t.Fatalf("the stop counted as a failed try: %+v %+v", s, s.Batch)
	}

	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	go func() { done <- h.Run(ctx) }()
	eventually(t, "the cursor past 120", func() bool { s, _ := store.state("orders-hook"); return s.Position.LSN == 120 })
	if n := hits.Load(); n != 2 {
		t.Fatalf("%d tries, want the cut-off batch sent once more", n)
	}
	cancel()
	<-done
}

// headersThen closes got after the first response's headers arrive.
func headersThen(next http.RoundTripper, got chan struct{}) http.RoundTripper {
	var once sync.Once
	return roundTrip(func(r *http.Request) (*http.Response, error) {
		resp, err := next.RoundTrip(r)
		once.Do(func() { close(got) })
		return resp, err
	})
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
