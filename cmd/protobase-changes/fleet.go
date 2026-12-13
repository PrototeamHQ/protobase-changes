package main

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/destination"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/serve"
)

// fleet runs the apps of one config at a time and serves them, and switches
// to the apps of another config without touching those both have alike.
type fleet struct {
	// listen is the address the endpoints serve on, which a reload cannot change.
	listen string
	apps   map[string]*app
	server *serve.Server
	log    *slog.Logger
	// failed stops the whole service, as an archiver's failure does.
	failed func(error)
}

func newFleet(listen string, log *slog.Logger, failed func(error)) *fleet {
	return &fleet{listen: listen, apps: map[string]*app{}, server: serve.New(nil, nil), log: log, failed: failed}
}

// apply runs the apps of cfg instead of the fleet's. It starts the apps cfg
// adds and stops those it leaves out. An app whose entry or key files'
// keys changed stops and starts again, as on a restart of the service, and
// the others go on untouched. Whether an app's database sleeps is no change
// of its entry: the app goes on, and only stops or starts reading it. The
// endpoints serve the new apps at once. When cfg cannot run, such as with
// another listen address, an unreadable key file or a catalog that cannot
// be opened, apply changes nothing.
func (f *fleet) apply(ctx context.Context, cfg config.Config) error {
	if cfg.Listen != f.listen {
		return fmt.Errorf("listen cannot change without a restart, from %q to %q", f.listen, cfg.Listen)
	}
	next := map[string]*app{}
	var fresh []*app
	for _, c := range cfg.Apps {
		a, err := load(c, f.log)
		if err == nil {
			if old, ok := f.apps[c.Name]; ok && old.same(a) {
				next[c.Name] = old
				continue
			}
			err = a.open(ctx, f.log)
		}
		if err != nil {
			for _, a := range fresh {
				a.close()
			}
			return err
		}
		next[c.Name] = a
		fresh = append(fresh, a)
	}

	f.server.Set(feedsOf(next), hubsOf(next))
	// Stopped before the new ones start: a changed app's new reader takes
	// the slot its old one held.
	for name, old := range f.apps {
		if next[name] != old {
			old.stop()
		}
	}
	for _, a := range fresh {
		a.start(ctx, f.log, f.failed)
	}
	for _, c := range cfg.Apps {
		next[c.Name].setSleeping(c.Sleeping)
	}
	f.apps = next
	return nil
}

// reload switches to the config read returns, or keeps running the current
// one and logs why when it is invalid or cannot run.
func (f *fleet) reload(ctx context.Context, read func() (config.Config, error)) {
	before := f.apps
	wasSleeping := sleepingOf(before)
	cfg, err := read()
	if err == nil {
		err = f.apply(ctx, cfg)
	}
	if err != nil {
		f.log.Error("the reload failed; the current config keeps running", "error", err.Error())
		return
	}
	started, stopped, restarted := compare(before, f.apps)
	slept, woke := switched(before, wasSleeping, f.apps)
	f.log.Info("reloaded the config", "started", started, "stopped", stopped, "restarted", restarted, "slept", slept, "woke", woke)
}

// stop stops every app.
func (f *fleet) stop() {
	for _, a := range f.apps {
		a.stop()
	}
	f.apps = map[string]*app{}
}

// compare names the apps after starts that before had not, those it stops,
// and those it runs anew under the same name.
func compare(before, after map[string]*app) (started, stopped, restarted []string) {
	for _, name := range slices.Sorted(maps.Keys(after)) {
		old, ok := before[name]
		switch {
		case !ok:
			started = append(started, name)
		case old != after[name]:
			restarted = append(restarted, name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(before)) {
		if _, ok := after[name]; !ok {
			stopped = append(stopped, name)
		}
	}
	return started, stopped, restarted
}

// sleepingOf returns whether each app's database sleeps.
func sleepingOf(apps map[string]*app) map[string]bool {
	out := map[string]bool{}
	for name, a := range apps {
		out[name] = a.sleeping()
	}
	return out
}

// switched names the apps that after kept from before whose database went
// to sleep, and those whose database woke. wasSleeping is whether each app
// of before slept.
func switched(before map[string]*app, wasSleeping map[string]bool, after map[string]*app) (slept, woke []string) {
	for _, name := range slices.Sorted(maps.Keys(after)) {
		a := after[name]
		if before[name] != a || wasSleeping[name] == a.sleeping() {
			continue
		}
		if a.sleeping() {
			slept = append(slept, name)
		} else {
			woke = append(woke, name)
		}
	}
	return slept, woke
}

func feedsOf(apps map[string]*app) map[string]*feed.Feed {
	out := map[string]*feed.Feed{}
	for name, a := range apps {
		out[name] = a.feed
	}
	return out
}

// hubsOf returns the hubs of the apps that keep a store.
func hubsOf(apps map[string]*app) map[string]*destination.Hub {
	out := map[string]*destination.Hub{}
	for name, a := range apps {
		if a.hub != nil {
			out[name] = a.hub
		}
	}
	return out
}
