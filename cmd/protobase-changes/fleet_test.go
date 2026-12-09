package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/keys"
)

// testApp is an app whose database cannot be reached, so its reader only
// fails and waits: these tests are about which apps run, not what they read.
func testApp(t *testing.T, name string, keyByte byte) config.App {
	t.Helper()
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte(base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{keyByte}, keys.Size))), 0o600); err != nil {
		t.Fatal(err)
	}
	return config.App{
		Name: name, DatabaseURL: "postgres://127.0.0.1:1/" + name, Slot: "protobase_changes", Publication: "protobase_changes",
		TailTransactions: 10, Issuer: "https://" + name + ".example", KeyFiles: []string{keyFile},
	}
}

func testFleet(t *testing.T, apps ...config.App) (*fleet, context.Context) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f := newFleet("127.0.0.1:0", slog.New(slog.NewTextHandler(io.Discard, nil)), func(err error) { t.Errorf("failed: %v", err) })
	t.Cleanup(func() {
		cancel()
		f.stop()
	})
	if err := f.apply(ctx, config.Config{Listen: f.listen, Apps: apps}); err != nil {
		t.Fatal(err)
	}
	return f, ctx
}

func TestApplyStartsStopsAndRestartsOnlyTheAppsThatChanged(t *testing.T) {
	shop, blog, docs := testApp(t, "shop", 1), testApp(t, "blog", 2), testApp(t, "docs", 3)
	f, ctx := testFleet(t, shop, blog)
	before := f.apps

	blog.TailTransactions = 20
	if err := f.apply(ctx, config.Config{Listen: f.listen, Apps: []config.App{shop, blog, docs}}); err != nil {
		t.Fatal(err)
	}
	started, stopped, restarted := compare(before, f.apps)
	if f.apps["shop"] != before["shop"] {
		t.Fatal("restarted an app whose entry did not change")
	}
	if got := strings.Join(started, ",") + "|" + strings.Join(stopped, ",") + "|" + strings.Join(restarted, ","); got != "docs||blog" {
		t.Fatalf("started|stopped|restarted = %s, want docs||blog", got)
	}
	if err := before["blog"].ctx.Err(); err == nil {
		t.Fatal("the changed app's old run goes on")
	}

	before = f.apps
	if err := f.apply(ctx, config.Config{Listen: f.listen, Apps: []config.App{shop}}); err != nil {
		t.Fatal(err)
	}
	if _, stopped, _ := compare(before, f.apps); strings.Join(stopped, ",") != "blog,docs" {
		t.Fatalf("stopped %v, want blog and docs", stopped)
	}
	if before["docs"].ctx.Err() == nil || f.apps["shop"] != before["shop"] {
		t.Fatal("removing apps did not stop just them")
	}
}

func TestApplyRestartsAnAppWhoseKeysChanged(t *testing.T) {
	shop := testApp(t, "shop", 1)
	f, ctx := testFleet(t, shop)
	before := f.apps["shop"]
	if err := os.WriteFile(shop.KeyFiles[0], []byte(base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{9}, keys.Size))), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.apply(ctx, config.Config{Listen: f.listen, Apps: []config.App{shop}}); err != nil {
		t.Fatal(err)
	}
	if f.apps["shop"] == before {
		t.Fatal("kept running the app on its old keys")
	}
}

func TestReloadKeepsTheConfigItCannotRun(t *testing.T) {
	shop := testApp(t, "shop", 1)
	missingKey := testApp(t, "blog", 2)
	missingKey.KeyFiles = []string{filepath.Join(t.TempDir(), "missing")}
	cases := map[string]func() (config.Config, error){
		"an invalid config": func() (config.Config, error) {
			return config.Config{}, errors.New("config: apps lists no app")
		},
		"another listen address": func() (config.Config, error) {
			return config.Config{Listen: "127.0.0.1:1", Apps: []config.App{shop}}, nil
		},
		"an unreadable key file": func() (config.Config, error) {
			return config.Config{Listen: "127.0.0.1:0", Apps: []config.App{shop, missingKey}}, nil
		},
	}
	for name, read := range cases {
		t.Run(name, func(t *testing.T) {
			f, ctx := testFleet(t, shop)
			var logged bytes.Buffer
			f.log = slog.New(slog.NewJSONHandler(&logged, nil))
			before := f.apps

			f.reload(ctx, read)
			if len(f.apps) != 1 || f.apps["shop"] != before["shop"] || before["shop"].ctx.Err() != nil {
				t.Fatal("the reload changed the running apps")
			}
			var line struct{ Level, Msg string }
			if err := json.Unmarshal(logged.Bytes(), &line); err != nil || line.Level != "ERROR" {
				t.Fatalf("logged %q, want one error", logged.String())
			}
		})
	}
}

func TestReloadReadsTheConfigFileAgain(t *testing.T) {
	shop, blog := testApp(t, "shop", 1), testApp(t, "blog", 2)
	path := filepath.Join(t.TempDir(), "changes.json")
	write := func(apps ...config.App) {
		data, err := json.Marshal(config.Config{Listen: "127.0.0.1:0", Apps: apps})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(shop)
	f, ctx := testFleet(t, shop)
	write(shop, blog)
	f.reload(ctx, func() (config.Config, error) { return readConfig(path) })
	if _, ok := f.apps["blog"]; !ok {
		t.Fatal("the reload did not start the app the file adds")
	}
}
