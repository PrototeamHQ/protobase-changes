//go:build load

package load

import (
	"context"
	"net/url"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// serverURL is the Postgres server the apps' databases are made on.
func serverURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("PCS_TEST_DATABASE_URL")
	if u == "" {
		t.Fatal("PCS_TEST_DATABASE_URL is not set")
	}
	return u
}

// newAppDB makes database name afresh on the server, with ddl and a
// publication of all its tables, and drops it, with its slot, once the test
// ends. Each app has a database of its own, as tenants of one server do, so
// one app's WAL costs the other's slot no decoding.
func newAppDB(t *testing.T, ctx context.Context, server, name, ddl string) appDB {
	t.Helper()
	admin, err := pgx.Connect(ctx, server)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	drop := func(ctx context.Context, admin *pgx.Conn) error {
		if _, err := admin.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1", name); err != nil {
			return err
		}
		_, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		return err
	}
	if err := drop(ctx, admin); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		admin, err := pgx.Connect(ctx, server)
		if err != nil {
			t.Error(err)
			return
		}
		defer admin.Close(ctx)
		if err := drop(ctx, admin); err != nil {
			t.Error(err)
		}
	})

	u, err := url.Parse(server)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	db, err := pgx.Connect(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	if _, err := db.Exec(ctx, ddl+"; CREATE PUBLICATION "+name+" FOR ALL TABLES"); err != nil {
		t.Fatal(err)
	}
	return appDB{name: name, url: u.String()}
}

// pool connects to db for the test.
func pool(t *testing.T, ctx context.Context, db appDB) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(ctx, db.url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// snapshot is the current snapshot of db, as a page that read now registers with.
func snapshot(ctx context.Context, db *pgxpool.Pool) (string, error) {
	var s string
	err := db.QueryRow(ctx, "SELECT pg_current_snapshot()::text").Scan(&s)
	return s, err
}

// mustSnapshot is snapshot, failing the test on an error.
func mustSnapshot(t *testing.T, ctx context.Context, db *pgxpool.Pool) string {
	t.Helper()
	s, err := snapshot(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
