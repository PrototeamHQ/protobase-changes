//go:build integration

package tests

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/reader"
)

// A publication that lists its tables, as one that keeps a job queue's
// table out, streams only those tables, and the revocations it must list.
func TestPublicationOfListedTables(t *testing.T) {
	url := databaseURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := connect(t, ctx, url)
	name := fmt.Sprintf("pcs_test_%d", time.Now().UnixNano())
	setUp(t, ctx, db, name)
	listed := name + "_listed"
	exec(t, ctx, db, fmt.Sprintf("CREATE TABLE %s_jobs (id int PRIMARY KEY, data text)", name))
	exec(t, ctx, db, fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s, changes.revocations", listed, name))
	t.Cleanup(func() {
		ctx := context.Background()
		waitInactive(t, ctx, db, listed)
		exec(t, ctx, db, fmt.Sprintf("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'", listed))
		exec(t, ctx, db, "DROP PUBLICATION "+listed)
		exec(t, ctx, db, fmt.Sprintf("DROP TABLE %s_jobs", name))
	})

	app := config.App{Name: "test", DatabaseURL: url, Slot: listed, Publication: listed, TailTransactions: 100}
	f := newFeed(t, app)
	stop := start(t, ctx, reader.New(app, f, slog.New(slog.NewTextHandler(io.Discard, nil)), nil))
	defer stop()
	waitFor(t, ctx, f, func() bool { _, err := f.Head(); return err == nil })
	from, _ := f.Head()

	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s_jobs (id, data) VALUES (1, repeat('x', 1000000))", name))
	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'hi')", name))
	sid := "s-" + name
	exec(t, ctx, db, fmt.Sprintf("INSERT INTO changes.revocations (sid, exp) VALUES ('%s', %d)", sid, time.Now().Add(time.Hour).Unix()))
	waitFor(t, ctx, f, func() bool { return f.Revoked.Revoked(sid, time.Now()) })

	entries, ok := f.Since(from.LSN)
	if !ok {
		t.Fatal("the feed dropped the transactions")
	}
	var tables []string
	for _, e := range entries {
		for _, c := range e.Tx.Changes {
			tables = append(tables, c.Table.Schema+"."+c.Table.Name)
		}
	}
	if want := fmt.Sprint([]string{"public." + name, "changes.revocations"}); fmt.Sprint(tables) != want {
		t.Fatalf("streamed changes of %v, want %s", tables, want)
	}
}
