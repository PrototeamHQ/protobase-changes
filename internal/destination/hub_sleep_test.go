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

func TestSleepEndsAPutStuckInTheStore(t *testing.T) {
	f := newFeed(t, 100)
	rc := newReceiver(t, ok)
	store := newMemStore()
	kept := setToken(t, now.Unix(), hook(rc.server.URL))
	h := startHub(t, f, store, kept, "")
	started(t, store, "orders-hook")

	stalled := make(chan struct{})
	store.mu.Lock()
	store.stall = stalled
	store.mu.Unlock()
	put := make(chan error, 1)
	go func() { put <- h.Put(context.Background(), setToken(t, now.Unix()+1)) }()
	<-stalled
	slept := make(chan struct{})
	go func() {
		h.SetSleeping(true)
		close(slept)
	}()
	select {
	case <-slept:
	case <-time.After(5 * time.Second):
		t.Fatal("a put stuck in the store held the sleep back")
	}
	if err := <-put; !errors.Is(err, ErrSleeping) {
		t.Fatalf("the stuck put ended with %v, want ErrSleeping", err)
	}
	store.mu.Lock()
	raw := store.raw["shop"]
	store.mu.Unlock()
	if raw != kept {
		t.Fatal("the stuck put replaced the kept set")
	}

	h.SetSleeping(false)
	if err := h.Put(context.Background(), setToken(t, now.Unix()+1)); err != nil {
		t.Fatalf("put once awake: %v", err)
	}
}

func TestAStopMidAnswerIsNoFailedTry(t *testing.T) {
	f := newFeed(t, 100)
	var hits atomic.Int32
	var mu sync.Mutex
	var ids []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		ids = append(ids, r.Header.Get("webhook-id"))
		mu.Unlock()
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
	// A transaction the batch did not hold comes in meanwhile.
	order(f, 130, "2", "", "open")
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
	eventually(t, "the cursor past 130", func() bool { s, _ := store.state("orders-hook"); return s.Position.LSN == 130 })
	mu.Lock()
	defer mu.Unlock()
	if len(ids) != 3 || ids[1] != ids[0] || ids[2] == ids[0] {
		t.Fatalf("webhook ids %q, want the cut-off batch once more under its id, then the next", ids)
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
