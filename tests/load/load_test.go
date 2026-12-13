//go:build load

package load

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// phase is one load the noisy app puts on the service while the quiet app's
// probe measures.
type phase struct {
	name string
	run  func(ctx context.Context) string
	// maxRise, when set, bounds how far the service's memory may rise over
	// the phase above where it started.
	maxRise int64
	// noGap, when set, fails the phase when a live query of the noisy app
	// ends with gap, as one does when matching falls behind.
	noGap bool
}

// TestLoad runs each phase in turn and reports, for each, what the quiet app
// saw and what the service took. It fails when the relay connection ends,
// when a change of the quiet app never reaches the relay, when one takes
// longer than a second, or when the noisy app's writers or a page's re-read
// fail.
func TestLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	server := serverURL(t)
	quietDB := newAppDB(t, ctx, server, "load_quiet", "CREATE TABLE items (id bigint PRIMARY KEY, tenant int NOT NULL, body text)")
	noisyDB := newAppDB(t, ctx, server, "load_noisy", `CREATE TABLE items (id bigint PRIMARY KEY, tenant int NOT NULL, user_id int NOT NULL, body text);
		CREATE TABLE blobs (id int PRIMARY KEY, tenant int NOT NULL, data text);
		CREATE TABLE bulk (id bigint PRIMARY KEY, body text)`)
	s := startService(t, []appDB{quietDB, noisyDB})
	quiet, noisy := pool(t, ctx, quietDB), pool(t, ctx, noisyDB)

	p := newProbe(quiet)
	quietPages, noisyPages := newPages("quiet", quiet), newPages("noisy", noisy)
	relay := dialRelay(t, ctx, s, p.heard, func(app, id string) {
		if app == "quiet" {
			quietPages.gap(id)
			return
		}
		noisyPages.gap(id)
	})
	quietPages.relay, noisyPages.relay = relay, relay
	rereadCtx, stopRereads := context.WithCancel(ctx)
	rereadErr := make(chan error, 2)
	var rereads sync.WaitGroup
	for _, pages := range []*pages{quietPages, noisyPages} {
		rereads.Go(func() {
			if err := pages.rereadLoop(rereadCtx); err != nil {
				rereadErr <- err
			}
		})
	}
	quietPages.openPage(ctx, "q", mustSnapshot(t, ctx, quiet), []string{"body"}, sub("items", eq("tenant", 1)))
	probeCtx, stopProbe := context.WithCancel(ctx)
	probeErr := make(chan error, 1)
	go func() { probeErr <- p.run(probeCtx) }()
	endProbe := sync.OnceFunc(func() {
		stopProbe()
		if err := <-probeErr; err != nil {
			t.Error(err)
		}
	})
	defer endProbe()
	// The first probes reach the relay once the service has caught up, and
	// after the page reads again if its snapshot came before the stream
	// started. The rows it read are never sent, so measuring starts after
	// them.
	if !p.waitHeard(ctx, time.Minute) {
		t.Fatal("no change of the quiet app reached the relay within a minute")
	}
	wait(ctx, 2*time.Second)
	p.restart()
	relay.take()
	s.stats.takePeak()

	report := newReport()
	for _, ph := range phases(t, noisy, noisyPages) {
		cpu, start, before := s.stats.cpu(), time.Now(), s.stats.rss()
		note := ph.run(ctx)
		// Changes already in flight settle before the phase is measured.
		wait(ctx, 3*time.Second)
		elapsed := time.Since(start)
		counts, sizes := relay.take()
		r := row{phase: ph.name, note: note, probe: p.take(), counts: counts, sizes: sizes,
			peak: s.stats.takePeak(), cpu: s.stats.cpu() - cpu, elapsed: elapsed}
		if ph.maxRise > 0 {
			rise := r.peak - before
			r.note += fmt.Sprintf("; the service's memory rose %d MiB", rise>>20)
			if rise > ph.maxRise {
				t.Errorf("%s: the service's memory rose %d MiB, more than %d MiB", ph.name, rise>>20, ph.maxRise>>20)
			}
		}
		if ph.noGap && counts["noisy gap"] > 0 {
			t.Errorf("%s: %d live queries of the noisy app ended with gap", ph.name, counts["noisy gap"])
		}
		report.add(r)
		t.Log(r.String())
		if r.probe.late > 0 || r.probe.maxDelay > time.Second {
			t.Errorf("%s: %d changes of the quiet app had not reached the relay a second after their commit, and the slowest heard took %s", ph.name, r.probe.late, r.probe.maxDelay)
		}
		select {
		case <-relay.ended:
			t.Fatalf("%s: the relay connection ended", ph.name)
		case err := <-rereadErr:
			t.Fatalf("%s: %v", ph.name, err)
		default:
		}
	}
	// The probe stops, and its last changes have 5 s to come: one that has
	// not by then, late when its phase ended or written since, is lost.
	endProbe()
	wait(ctx, 5*time.Second)
	if slowest, lost := p.finish(); lost > 0 || slowest > time.Second {
		t.Errorf("after the last phase, %d changes of the quiet app never reached the relay, and the slowest heard took %s", lost, slowest)
	}
	// A re-read may have failed since the last phase.
	stopRereads()
	rereads.Wait()
	close(rereadErr)
	for err := range rereadErr {
		t.Error(err)
	}
	out := report.String()
	t.Log("\n" + out)
	if path := os.Getenv("PCS_LOAD_REPORT"); path != "" {
		if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
			t.Error(err)
		}
	}
}

func phases(t *testing.T, noisy *pgxpool.Pool, pages *pages) []phase {
	exec := func(ctx context.Context, sql string) {
		if _, err := noisy.Exec(ctx, sql); err != nil {
			t.Errorf("%s: %v", sql[:min(len(sql), 80)], err)
		}
	}
	// openUsers opens a page of each user from first, as a chat's member
	// pages are, led by the tenant they share.
	openUsers := func(ctx context.Context, prefix string, first, n int) {
		snap := mustSnapshot(t, ctx, noisy)
		for i := first; i < first+n; i++ {
			pages.openPage(ctx, fmt.Sprint(prefix, i), snap, []string{"body"}, sub("items", and(eq("tenant", 1), eq("user_id", i))))
		}
	}
	// checkedFlood is flood, failing the test, without stopping it, on an
	// error.
	checkedFlood := func(ctx context.Context, writers int, d time.Duration, write func(context.Context) error) int64 {
		n, err := flood(ctx, writers, d, write)
		if err != nil {
			t.Errorf("writers: %v", err)
		}
		return n
	}
	var nextID atomic.Int64
	nextID.Store(10_000_000)
	// insertTen inserts 10 rows, each of one of 12,000 users.
	insertTen := func(ctx context.Context) error {
		var rows []string
		for range 10 {
			rows = append(rows, fmt.Sprintf("(%d, 1, %d, 'w')", nextID.Add(1), nextID.Load()%12000))
		}
		_, err := noisy.Exec(ctx, "INSERT INTO items (id, tenant, user_id, body) VALUES "+strings.Join(rows, ","))
		return err
	}
	return []phase{
		{name: "baseline", run: func(ctx context.Context) string {
			wait(ctx, 5*time.Second)
			return "nothing else runs"
		}},
		{name: "million-row transaction", maxRise: 64 << 20, run: func(ctx context.Context) string {
			exec(ctx, "INSERT INTO bulk SELECT g, repeat('x', 100) FROM generate_series(1, 1000000) g")
			wait(ctx, 10*time.Second)
			return "no page is open; one transaction inserts 1,000,000 rows of 100 bytes, which the service keeps as a marker of its table"
		}},
		{name: "huge transaction", run: func(ctx context.Context) string {
			openUsers(ctx, "u", 0, 1000)
			wait(ctx, 2*time.Second)
			exec(ctx, "INSERT INTO items SELECT g, 1, g % 1000, repeat('x', 100) FROM generate_series(1, 1000000) g")
			wait(ctx, 10*time.Second)
			pages.closeAll(ctx)
			return "1,000 pages, each of one user, then one transaction inserts 1,000,000 rows, 1,000 for each user"
		}},
		{name: "huge rows", run: func(ctx context.Context) string {
			snap := mustSnapshot(t, ctx, noisy)
			for i := range 50 {
				pages.openPage(ctx, fmt.Sprint("b", i), snap, []string{"data"}, sub("blobs", eq("tenant", 1)))
			}
			wait(ctx, 2*time.Second)
			exec(ctx, "INSERT INTO blobs SELECT g, 1, repeat(md5(g::text), 10000000 / 32) FROM generate_series(1, 20) g")
			wait(ctx, 10*time.Second)
			pages.closeAll(ctx)
			return "50 pages of every blob, then one transaction inserts 20 rows of 10 MB"
		}},
		{name: "unindexed live queries", run: func(ctx context.Context) string {
			snap := mustSnapshot(t, ctx, noisy)
			for i := range 1000 {
				pages.openPage(ctx, fmt.Sprint("x", i), snap, []string{"body"}, sub("items", map[string]any{"gt": []any{"id", i}}))
			}
			wait(ctx, 2*time.Second)
			pages.closeAll(ctx)
			return "1,000 pages whose only condition is a range"
		}},
		{name: "live queries on absent columns", noGap: true, run: func(ctx context.Context) string {
			snap := mustSnapshot(t, ctx, noisy)
			for i := range 100 {
				subs := make([]map[string]any, 999)
				for j := range subs {
					subs[j] = sub("items", eq(fmt.Sprint("absent_", i*999+j), 1))
				}
				pages.openPage(ctx, fmt.Sprint("a", i), snap, []string{"body"}, subs...)
			}
			wait(ctx, 2*time.Second)
			n := checkedFlood(ctx, 4, 15*time.Second, insertTen)
			pages.closeAll(ctx)
			return fmt.Sprintf("100 pages of 999 equalities each, on 99,900 columns the table lacks, then 4 writers commit %d transactions of 10 rows in 15 s", n)
		}},
		{name: "live queries of a whole table", run: func(ctx context.Context) string {
			snap := mustSnapshot(t, ctx, noisy)
			for i := range 10000 {
				pages.openPage(ctx, fmt.Sprint("w", i), snap, []string{"body"}, sub("items", nil))
			}
			wait(ctx, 2*time.Second)
			n := checkedFlood(ctx, 4, 15*time.Second, insertTen)
			pages.closeAll(ctx)
			return fmt.Sprintf("10,000 pages of every row of the table, then 4 writers commit %d transactions of 10 rows in 15 s", n)
		}},
		{name: "thousands of live queries", run: func(ctx context.Context) string {
			openUsers(ctx, "m", 0, 12000)
			wait(ctx, 2*time.Second)
			n := checkedFlood(ctx, 4, 15*time.Second, insertTen)
			return fmt.Sprintf("12,000 pages of one user each, then 4 writers commit %d transactions of 10 rows in 15 s", n)
		}},
		{name: "write flood", run: func(ctx context.Context) string {
			n := checkedFlood(ctx, 16, 15*time.Second, func(ctx context.Context) error {
				id := nextID.Add(1)
				_, err := noisy.Exec(ctx, "INSERT INTO items (id, tenant, user_id, body) VALUES ($1, 1, $2, 'w')", id, id%12000)
				return err
			})
			pages.closeAll(ctx)
			return fmt.Sprintf("the pages stay open, and 16 writers commit %d one-row transactions in 15 s", n)
		}},
		{name: "pages opened while the tail is full", noGap: true, run: func(ctx context.Context) string {
			// 12,000 one-row transactions fill the noisy app's tail of 10,000
			// by count, well under its bytes, after which each transaction
			// drops the oldest. One statement commits them, without waiting
			// for the disk, as only the stream reads them.
			last := nextID.Add(12000)
			exec(ctx, fmt.Sprintf(`DO $$ BEGIN
				PERFORM set_config('synchronous_commit', 'off', false);
				FOR i IN %d..%d LOOP
					INSERT INTO items (id, tenant, user_id, body) VALUES (i, 1, i %% 5000, 'w');
					COMMIT;
				END LOOP;
				PERFORM set_config('synchronous_commit', 'on', false);
			END $$`, last-11999, last))
			// Writers then drop a transaction every 5 ms or more, each a
			// change of a user whose page opens, while the tail takes 50 s or
			// more to turn over: a page is placed long before the tail drops
			// what its snapshot did not see, so no gap is its own.
			written := make(chan int64, 1)
			go func() {
				written <- checkedFlood(ctx, 2, 15*time.Second, func(ctx context.Context) error {
					wait(ctx, 10*time.Millisecond)
					id := nextID.Add(1)
					_, err := noisy.Exec(ctx, "INSERT INTO items (id, tenant, user_id, body) VALUES ($1, 1, $2, 'w')", id, id%5000)
					return err
				})
			}()
			wait(ctx, time.Second)
			snap := mustSnapshot(t, ctx, noisy)
			for i := range 5000 {
				pages.openPage(ctx, fmt.Sprint("t", i), snap, nil, sub("items", and(eq("tenant", 1), eq("user_id", i))))
			}
			n := <-written
			pages.closeAll(ctx)
			return fmt.Sprintf("12,000 one-row transactions fill the tail of 10,000; then 2 writers commit %d more in 15 s, each dropping the oldest, while 5,000 pages of the users they change open", n)
		}},
		{name: "register flood", run: func(ctx context.Context) string {
			wait(ctx, 2*time.Second)
			openUsers(ctx, "f", 0, 30000)
			wait(ctx, 5*time.Second)
			pages.closeAll(ctx)
			return "30,000 registers sent at once"
		}},
	}
}

// flood runs write on writers connections for d, and returns how many
// succeeded. It stops at the first error that d running out did not cause,
// and returns it, as it returns an error when no write succeeded.
func flood(ctx context.Context, writers int, d time.Duration, write func(context.Context) error) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	var n atomic.Int64
	errs := make(chan error, writers)
	for range writers {
		go func() {
			for ctx.Err() == nil {
				err := write(ctx)
				if err == nil {
					n.Add(1)
					continue
				}
				if ctx.Err() == nil {
					cancel()
					errs <- err
					return
				}
			}
			errs <- nil
		}()
	}
	var first error
	for range writers {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	if first == nil && n.Load() == 0 {
		first = fmt.Errorf("no write succeeded in %s", d)
	}
	return n.Load(), first
}
