//go:build integration

package tests

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/reader"
	"github.com/PrototeamHQ/protobase-changes/internal/slot"
	"github.com/PrototeamHQ/protobase-changes/internal/visibility"
)

// Postgres makes a slot in steps, each waiting for the transactions open at
// the one before. When those roll back and another stays open, the new slot's
// snapshot ends below its start: xmin moved on, and xmax only does at a commit.
func TestNewSlotWhileTransactionsRollBack(t *testing.T) {
	url := databaseURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := connect(t, ctx, url)
	name := fmt.Sprintf("pcs_test_%d", time.Now().UnixNano())
	app := config.App{Name: "test", DatabaseURL: url, Slot: name, Publication: name, TailTransactions: 100}
	setUp(t, ctx, db, name)

	type snapshot struct {
		lsn        pglogrepl.LSN
		xmin, xmax uint64
	}
	snapshots := make(chan snapshot, 1)
	readSnapshot := func(ctx context.Context, s reader.Snapshot) error {
		tx, err := slot.BeginSnapshot(ctx, connect(t, ctx, url), s.Name)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		got := snapshot{lsn: s.LSN}
		err = tx.QueryRow(ctx, `SELECT pg_snapshot_xmin(s)::text::bigint, pg_snapshot_xmax(s)::text::bigint
			FROM pg_current_snapshot() s`).Scan(&got.xmin, &got.xmax)
		snapshots <- got
		return err
	}
	tl := newFeed(t, app)
	r := reader.New(app, tl, slog.New(slog.NewTextHandler(io.Discard, nil)), readSnapshot)

	first, firstXid := openTransaction(t, ctx, url)
	stop := start(t, ctx, r)
	defer stop()
	waitAwaited(t, ctx, db, firstXid)
	second, secondXid := openTransaction(t, ctx, url)
	exec(t, ctx, first, "ROLLBACK")
	waitAwaited(t, ctx, db, secondXid)
	open, _ := openTransaction(t, ctx, url)
	exec(t, ctx, second, "ROLLBACK")

	var exported snapshot
	select {
	case exported = <-snapshots:
	case <-ctx.Done():
		t.Fatal("timed out waiting for the snapshot")
	}
	if exported.xmax >= exported.xmin {
		t.Fatalf("the slot's snapshot is %d:%d:, want one that ends below its start", exported.xmin, exported.xmax)
	}

	// A page that reads now misses the open transaction, and gets it from the stream.
	var text string
	if err := db.QueryRow(ctx, "SELECT pg_current_snapshot()::text").Scan(&text); err != nil {
		t.Fatal(err)
	}
	page, err := visibility.Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, ctx, open, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'open')", name))
	exec(t, ctx, open, "COMMIT")
	waitFor(t, ctx, tl, func() bool { return len(mine(t, tl, name, exported.lsn)) == 1 })
	from, ok, err := tl.SnapshotStart(page)
	if err != nil || !ok {
		t.Fatalf("a page of snapshot %s: ok %v, %v", text, ok, err)
	}
	if got := mine(t, tl, name, from); len(got) != 1 {
		t.Fatalf("the page gets %d transactions, want the open one", len(got))
	}
}

// openTransaction begins a transaction with an xid on a connection of its own.
func openTransaction(t *testing.T, ctx context.Context, url string) (conn *pgx.Conn, xid string) {
	t.Helper()
	conn = connect(t, ctx, url)
	exec(t, ctx, conn, "BEGIN")
	if err := conn.QueryRow(ctx, "SELECT pg_current_xact_id()::xid::text").Scan(&xid); err != nil {
		t.Fatal(err)
	}
	return conn, xid
}

// waitAwaited waits until a slot being made waits for the transaction to end.
func waitAwaited(t *testing.T, ctx context.Context, db *pgx.Conn, xid string) {
	t.Helper()
	for {
		var awaited bool
		err := db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			WHERE a.backend_type = 'walsender' AND NOT l.granted AND l.transactionid::text = $1)`, xid).Scan(&awaited)
		if err != nil {
			t.Fatal(err)
		}
		if awaited {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for the slot to wait for a transaction")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
