//go:build integration

package tests

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/config"
	"github.com/PrototeamHQ/protobase-changes/internal/reader"
)

// TestFullReplicaIdentityKeysByThePrimaryKey reads a table under REPLICA
// IDENTITY FULL, whose WAL names no key, and keys its changes by the primary
// key the catalogue holds, without the columns its index includes.
func TestFullReplicaIdentityKeysByThePrimaryKey(t *testing.T) {
	url := databaseURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db := connect(t, ctx, url)
	name := fmt.Sprintf("pcs_test_%d", time.Now().UnixNano())
	setUp(t, ctx, db, name)
	exec(t, ctx, db, fmt.Sprintf("ALTER TABLE %s REPLICA IDENTITY FULL", name))
	// A column the index includes is not part of the key.
	exec(t, ctx, db, fmt.Sprintf("ALTER TABLE %[1]s DROP CONSTRAINT %[1]s_pkey, ADD PRIMARY KEY (id) INCLUDE (body)", name))
	app := config.App{Name: "test", DatabaseURL: url, Slot: name, Publication: name, TailTransactions: 100}
	f := newFeed(t, app)
	stop := start(t, ctx, reader.New(app, f, slog.New(slog.NewTextHandler(io.Discard, nil)), nil))
	defer stop()
	waitFor(t, ctx, f, func() bool { _, err := f.Head(); return err == nil })
	head, err := f.Head()
	if err != nil {
		t.Fatal(err)
	}

	exec(t, ctx, db, fmt.Sprintf("INSERT INTO %s (id, body) VALUES (1, 'hi')", name))
	exec(t, ctx, db, fmt.Sprintf("UPDATE %s SET id = 2, body = 'hey' WHERE id = 1", name))
	exec(t, ctx, db, fmt.Sprintf("DELETE FROM %s WHERE id = 2", name))

	ours := func() []*change.Transaction { return mine(t, f, name, head.LSN) }
	waitFor(t, ctx, f, func() bool { return len(ours()) == 3 })
	var got []change.Change
	for _, tx := range ours() {
		got = append(got, tx.Changes...)
	}
	for _, col := range got[0].Columns {
		if col.Key != (col.Name == "id") {
			t.Fatalf("column %s marked key %v", col.Name, col.Key)
		}
	}
	table := change.Table{Schema: "public", Name: name}
	id := func(s string) change.Row { return change.Row{"id": text(s)} }
	row := func(id, body string) change.Row { return change.Row{"id": text(id), "body": text(body)} }
	assertChanges(t, got, []change.Change{
		{Table: table, Operation: change.Insert, Key: id("1"), NewRow: row("1", "hi")},
		{Table: table, Operation: change.Update, Key: id("1"), OldRowKind: change.OldFull, OldRow: row("1", "hi"), NewRow: row("2", "hey")},
		{Table: table, Operation: change.Delete, Key: id("2"), OldRowKind: change.OldFull, OldRow: row("2", "hey")},
	})
}
