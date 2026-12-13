package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
)

// logLines is a log the tests read the messages of while the fleet writes it.
type logLines struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logLines) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for line := range strings.Lines(l.buf.String()) {
		var m struct{ Msg string }
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m.Msg)
		}
	}
	return out
}

// waitLogged waits until the log holds msg.
func (l *logLines) waitLogged(t *testing.T, msg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !slices.Contains(l.messages(), msg) {
		if time.Now().After(deadline) {
			t.Fatalf("logged %q, want %q", l.messages(), msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

const streamStopped = "the change stream stopped; reading again after a wait"

// sleepingFleet runs apps in a fleet whose log the test reads.
func sleepingFleet(t *testing.T, apps ...config.App) (*fleet, context.Context, *logLines) {
	t.Helper()
	logged := &logLines{}
	ctx, cancel := context.WithCancel(context.Background())
	f := newFleet("127.0.0.1:0", slog.New(slog.NewJSONHandler(logged, nil)), func(err error) { t.Errorf("failed: %v", err) })
	t.Cleanup(func() {
		cancel()
		f.stop()
	})
	if err := f.apply(ctx, config.Config{Listen: f.listen, Apps: apps}); err != nil {
		t.Fatal(err)
	}
	return f, ctx, logged
}

func TestAnAppThatStartsSleepingReachesNoDatabase(t *testing.T) {
	shop := testApp(t, "shop", 1)
	shop.Sleeping = true
	f, _, logged := sleepingFleet(t, shop)
	// An awake app's reader fails at once on the unreachable database.
	time.Sleep(200 * time.Millisecond)
	if got := logged.messages(); len(got) != 0 || !f.apps["shop"].sleeping() {
		t.Fatalf("a sleeping app logged %q", got)
	}
}

func TestSleepKeepsTheAppAndStopsReadingQuietly(t *testing.T) {
	shop, blog := testApp(t, "shop", 1), testApp(t, "blog", 2)
	f, ctx, logged := sleepingFleet(t, shop, blog)
	logged.waitLogged(t, streamStopped)
	before := f.apps

	shop.Sleeping = true
	f.reload(ctx, func() (config.Config, error) {
		return config.Config{Listen: f.listen, Apps: []config.App{shop, blog}}, nil
	})
	if f.apps["shop"] != before["shop"] || before["shop"].ctx.Err() != nil || f.apps["blog"] != before["blog"] {
		t.Fatal("the sleep restarted an app")
	}
	if !f.apps["shop"].sleeping() || f.apps["blog"].sleeping() {
		t.Fatal("the sleep did not stop just the app it names")
	}
	logged.waitLogged(t, "reloaded the config")

	// Past the first wait after a failure, when an awake reader tries again.
	failures := countShop(logged)
	time.Sleep(1500 * time.Millisecond)
	if got := countShop(logged); got != failures {
		t.Fatalf("the sleeping app logged %d more failures", got-failures)
	}
}

func TestWakeReadsAgainAtOnce(t *testing.T) {
	shop := testApp(t, "shop", 1)
	shop.Sleeping = true
	f, ctx, logged := sleepingFleet(t, shop)
	before := f.apps["shop"]

	shop.Sleeping = false
	woke := time.Now()
	f.reload(ctx, func() (config.Config, error) { return config.Config{Listen: f.listen, Apps: []config.App{shop}}, nil })
	if f.apps["shop"] != before || f.apps["shop"].sleeping() {
		t.Fatal("the wake restarted the app or left it sleeping")
	}
	logged.waitLogged(t, streamStopped)
	if waited := time.Since(woke); waited >= time.Second {
		t.Fatalf("the reader read again %v after the wake, want at once", waited)
	}
}

func TestReloadLogsTheAppsThatSleptAndWoke(t *testing.T) {
	shop, blog := testApp(t, "shop", 1), testApp(t, "blog", 2)
	blog.Sleeping = true
	f, ctx, logged := sleepingFleet(t, shop, blog)

	shop.Sleeping, blog.Sleeping = true, false
	f.reload(ctx, func() (config.Config, error) {
		return config.Config{Listen: f.listen, Apps: []config.App{shop, blog}}, nil
	})
	logged.mu.Lock()
	defer logged.mu.Unlock()
	for line := range strings.Lines(logged.buf.String()) {
		var m struct {
			Msg         string
			Slept, Woke []string
		}
		if json.Unmarshal([]byte(line), &m) != nil || m.Msg != "reloaded the config" {
			continue
		}
		if !slices.Equal(m.Slept, []string{"shop"}) || !slices.Equal(m.Woke, []string{"blog"}) {
			t.Fatalf("slept %v and woke %v, want shop and blog", m.Slept, m.Woke)
		}
		return
	}
	t.Fatal("the reload logged nothing")
}

// countShop counts the failures shop's runs logged.
func countShop(l *logLines) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for line := range strings.Lines(l.buf.String()) {
		var m struct{ Level, App string }
		if json.Unmarshal([]byte(line), &m) == nil && m.App == "shop" && m.Level == "ERROR" {
			n++
		}
	}
	return n
}
