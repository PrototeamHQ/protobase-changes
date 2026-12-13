//go:build load

package load

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// pages are an app's open pages, each with one registration. A page whose
// registration gets gap reads again after a second and registers anew, as
// the relay's pages do.
type pages struct {
	app   string
	db    *pgxpool.Pool
	relay *relayClient

	mu     sync.Mutex
	open   map[string]page
	reread map[string]bool

	// sending orders the registers of rereadLoop against closeAll, so a
	// page is either registered before closeAll unregisters it or, closed,
	// not registered at all. gap, which the relay's reader calls, never
	// takes it.
	sending sync.Mutex
}

type page struct {
	fields []string
	subs   []map[string]any
}

func newPages(app string, db *pgxpool.Pool) *pages {
	return &pages{app: app, db: db, open: map[string]page{}, reread: map[string]bool{}}
}

// rereadLoop registers the pages that got gap again, once a second, until
// ctx ends. It returns the error of a snapshot it could not take, after
// which no page reads again.
func (p *pages) rereadLoop(ctx context.Context) error {
	for {
		wait(ctx, time.Second)
		if ctx.Err() != nil {
			return nil
		}
		p.mu.Lock()
		ids := p.reread
		p.reread = map[string]bool{}
		p.mu.Unlock()
		if len(ids) == 0 {
			continue
		}
		snap, err := snapshot(ctx, p.db)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("the %s app's pages cannot read again: %w", p.app, err)
		}
		p.registerOpen(ctx, ids, snap)
	}
}

// registerOpen registers again those of ids that are still open, from snap.
func (p *pages) registerOpen(ctx context.Context, ids map[string]bool, snap string) {
	p.sending.Lock()
	defer p.sending.Unlock()
	for id := range ids {
		p.mu.Lock()
		pg, ok := p.open[id]
		p.mu.Unlock()
		if ok {
			p.relay.register(ctx, p.app, id, snap, pg.fields, pg.subs...)
		}
	}
}

// gap queues page id to read again.
func (p *pages) gap(id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.open[id]; ok {
		p.reread[id] = true
	}
}

// openPage registers page id from a snapshot just taken.
func (p *pages) openPage(ctx context.Context, id, snap string, fields []string, subs ...map[string]any) {
	p.mu.Lock()
	p.open[id] = page{fields: fields, subs: subs}
	p.mu.Unlock()
	p.relay.register(ctx, p.app, id, snap, fields, subs...)
}

// closeAll unregisters every open page.
func (p *pages) closeAll(ctx context.Context) {
	p.sending.Lock()
	defer p.sending.Unlock()
	p.mu.Lock()
	open := p.open
	p.open, p.reread = map[string]page{}, map[string]bool{}
	p.mu.Unlock()
	for id := range open {
		p.relay.unregister(ctx, p.app, id)
	}
}
