//go:build load

package load

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// probeEvery is how often the quiet app writes a row its page follows.
const probeEvery = 50 * time.Millisecond

// probe writes a row of the quiet app every probeEvery, as a quiet tenant
// does, and measures how long each takes from its commit to its change
// reaching the relay.
type probe struct {
	db *pgxpool.Pool

	mu sync.Mutex
	// committed holds when each row not heard of yet committed, and early
	// when each row heard of before its commit returned was heard of.
	committed, early map[string]time.Time
	// overdue holds the rows a take found unheard over a second after their
	// commit: late then, and lost if never heard.
	overdue   map[string]bool
	latencies []time.Duration
	// writes are the commits since the last take, and slowWrites those that
	// took Postgres longer than probeEvery.
	writes, slowWrites int
}

func newProbe(db *pgxpool.Pool) *probe {
	return &probe{db: db, committed: map[string]time.Time{}, early: map[string]time.Time{}, overdue: map[string]bool{}}
}

// run writes rows until ctx ends.
func (p *probe) run(ctx context.Context) error {
	tick := time.NewTicker(probeEvery)
	defer tick.Stop()
	for id := 1; ; id++ {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		start := time.Now()
		if _, err := p.db.Exec(ctx, "INSERT INTO items (id, tenant, body) VALUES ($1, 1, 'probe')", id); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		done := time.Now()
		p.mu.Lock()
		key := strconv.Itoa(id)
		if _, ok := p.early[key]; ok {
			delete(p.early, key)
			p.latencies = append(p.latencies, 0)
		} else {
			p.committed[key] = done
		}
		p.writes++
		if done.Sub(start) > probeEvery {
			p.slowWrites++
		}
		p.mu.Unlock()
	}
}

// heard records that the change of row id reached the relay at at.
func (p *probe) heard(id string, at time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.overdue[id] {
		delete(p.overdue, id)
		return
	}
	committed, ok := p.committed[id]
	if !ok {
		p.early[id] = at
		return
	}
	delete(p.committed, id)
	p.latencies = append(p.latencies, max(0, at.Sub(committed)))
}

// waitHeard waits up to d for the first row to reach the relay, and reports
// whether one did.
func (p *probe) waitHeard(ctx context.Context, d time.Duration) bool {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	for {
		p.mu.Lock()
		heard := len(p.latencies) > 0
		p.mu.Unlock()
		if heard {
			return true
		}
		wait(ctx, 100*time.Millisecond)
		if ctx.Err() != nil {
			return false
		}
	}
}

// probeResult is what the quiet app saw over one phase.
type probeResult struct {
	writes, slowWrites int
	// late counts the rows committed over a second before the phase ended
	// that had not reached the relay by then.
	late               int
	p50, p99, maxDelay time.Duration
}

// take returns what the probe measured since the last take.
func (p *probe) take() probeResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	r := probeResult{writes: p.writes, slowWrites: p.slowWrites}
	cutoff := time.Now().Add(-time.Second)
	for id, at := range p.committed {
		if at.Before(cutoff) {
			r.late++
			p.overdue[id] = true
			delete(p.committed, id)
		}
	}
	if n := len(p.latencies); n > 0 {
		slices.Sort(p.latencies)
		r.p50, r.p99, r.maxDelay = p.latencies[n/2], p.latencies[n*99/100], p.latencies[n-1]
	}
	p.latencies, p.writes, p.slowWrites = nil, 0, 0
	return r
}

// restart forgets what the probe measured so far, the rows it found late
// included.
func (p *probe) restart() {
	p.take()
	p.mu.Lock()
	defer p.mu.Unlock()
	p.overdue = map[string]bool{}
}

// finish returns, once the probe has stopped writing, the slowest change
// heard since the last take, and how many rows have not reached the relay:
// those found late and those written since.
func (p *probe) finish() (slowest time.Duration, lost int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, d := range p.latencies {
		slowest = max(slowest, d)
	}
	return slowest, len(p.overdue) + len(p.committed)
}
