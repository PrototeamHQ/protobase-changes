package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/apache/iceberg-go/catalog"

	"github.com/PrototeamHQ/protobase-changes/internal/archive"
	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/confirm"
	"github.com/PrototeamHQ/protobase-changes/internal/destination"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/keys"
	"github.com/PrototeamHQ/protobase-changes/internal/reader"
	"github.com/PrototeamHQ/protobase-changes/internal/store"
	"github.com/PrototeamHQ/protobase-changes/internal/supervise"
)

// app is one followed app and everything that runs for it, none of it
// shared with another app: its feed, its store and hub when it keeps one,
// and its catalog when it archives.
type app struct {
	cfg  config.App
	feed *feed.Feed
	// store and hub are nil without a store, catalog without an archive.
	store   *store.SQL
	hub     *destination.Hub
	catalog catalog.Catalog

	// ctx is what start runs the app under, until stop cancels it.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	// awake runs what reaches the app's database, only while it is awake.
	awake *supervise.Group
}

// load reads the app's keys and relay keys and makes its feed, opening nothing yet.
func load(cfg config.App, log *slog.Logger) (*app, error) {
	ring, err := keys.Load(cfg.KeyFiles)
	if err != nil {
		return nil, fmt.Errorf("app %s: %w", cfg.Name, err)
	}
	f, err := feed.New(cfg, ring, log)
	if err != nil {
		return nil, err
	}
	if f.RelayKeys, err = keys.Load(cfg.RelayKeyFiles); err != nil {
		return nil, fmt.Errorf("app %s: %w", cfg.Name, err)
	}
	return &app{cfg: cfg, feed: f}, nil
}

// same reports whether b would run as a does: the same config and keys.
// Whether the database sleeps is no part of it, as setSleeping switches it.
func (a *app) same(b *app) bool {
	ac, bc := a.cfg, b.cfg
	ac.Sleeping, bc.Sleeping = false, false
	return reflect.DeepEqual(ac, bc) &&
		slices.EqualFunc(a.feed.Keys, b.feed.Keys, bytes.Equal) &&
		slices.EqualFunc(a.feed.RelayKeys, b.feed.RelayKeys, bytes.Equal)
}

// open opens the app's store and makes its hub, which checks the store when
// it runs, and opens its catalog.
func (a *app) open(ctx context.Context, log *slog.Logger) error {
	if a.cfg.Store != nil {
		s, err := store.Open(*a.cfg.Store)
		if err != nil {
			return fmt.Errorf("app %s: %w", a.cfg.Name, err)
		}
		a.store = s
		sender := &destination.Sender{Client: &http.Client{}, FunctionsURL: a.cfg.FunctionsURL, Now: time.Now}
		a.hub = destination.NewHub(a.feed, s, sender, log)
	}
	if a.cfg.Archive != nil {
		cat, err := archive.Open(ctx, a.cfg.Name, a.cfg.Archive.Catalog)
		if err != nil {
			a.close()
			return fmt.Errorf("app %s: %w", a.cfg.Name, err)
		}
		a.catalog = cat
	}
	return nil
}

// start runs the app's reader, its hub, and its archiver or else its
// confirmer, until stop or ctx ends. A reader, hub or confirmer that fails
// runs again after a wait, on its own, so the app's database or store holds
// back no other app. An archiver that fails calls failed: only a fresh start
// reads the changes it had not archived again from the slot. The reader,
// hub and confirmer run only while the app's database is awake, as
// setSleeping switches it; the archiver reaches no database and goes on.
func (a *app) start(ctx context.Context, log *slog.Logger, failed func(error)) {
	a.ctx, a.cancel = context.WithCancel(ctx)
	ctx = a.ctx
	a.awake = supervise.NewGroup(supervise.Default)
	r := reader.New(a.cfg, a.feed, log, nil)
	a.supervise(log, "the change stream stopped; reading again after a wait", r.Run)
	if a.hub != nil {
		a.supervise(log, "delivery stopped; delivering again after a wait", a.hub.Run)
	}
	if a.catalog == nil {
		stored := confirm.Stored(confirm.NoDestinations)
		if a.hub != nil {
			stored = a.hub.Stored
		}
		a.supervise(log, "confirming the slot stopped; confirming again after a wait", confirm.New(a.cfg.DatabaseURL, a.feed, r, stored).Run)
	} else {
		run := archive.New(*a.cfg.Archive, a.catalog, a.feed, r).Run
		a.wg.Go(func() {
			if err := run(ctx); err != nil && ctx.Err() == nil {
				failed(fmt.Errorf("app %s archive: %w", a.cfg.Name, err))
			}
		})
	}
	a.setSleeping(a.cfg.Sleeping)
}

// supervise adds run to what runs while the app's database is awake.
func (a *app) supervise(log *slog.Logger, stopped string, run func(context.Context) error) {
	a.awake.Add(run, func(err error) {
		log.Error(stopped, "app", a.cfg.Name, "error", err.Error())
	})
}

// sleeping reports whether the app's database sleeps.
func (a *app) sleeping() bool { return !a.awake.Awake() }

// setSleeping stops what reaches the app's database while it sleeps, with
// no retry and nothing logged, and starts it again at once when it wakes. Its feed,
// with every consumer, live query and relay connection on it, stays as it
// is: the slot holds the WAL meanwhile, so the reader resumes after the last
// change the feed took in. Its hub takes no put or resume meanwhile.
func (a *app) setSleeping(sleeping bool) {
	if sleeping {
		a.hubSleeping(true)
		a.awake.Sleep()
		return
	}
	a.awake.Wake(a.ctx)
	a.hubSleeping(false)
}

func (a *app) hubSleeping(sleeping bool) {
	if a.hub != nil {
		a.hub.SetSleeping(sleeping)
	}
}

// stop ends what start runs, waits for it and closes the store. The slot
// stays as it is, never dropped.
func (a *app) stop() {
	a.cancel()
	a.wg.Wait()
	a.awake.Sleep()
	a.close()
}

// close closes what open opened.
func (a *app) close() {
	if a.store != nil {
		a.store.Close()
	}
}
