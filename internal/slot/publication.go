// Package slot prepares the publication and replication slot of one app database.
package slot

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/PrototeamHQ/protobase-changes/internal/revoke"
)

// CheckPublication fails unless the publication publishes every insert,
// update, delete and truncate of its tables, and, unless it is of all
// tables, revoke.Table among them, every row and the columns the service
// reads: the service reads every revocation from the stream. Row filters and
// column lists came in Postgres 15, so they are read through to_jsonb, which
// leaves them out on Postgres 14.
func CheckPublication(ctx context.Context, conn *pgconn.PgConn, name string) error {
	revocations := revoke.Table.Schema + "." + revoke.Table.Name
	rows, err := query(ctx, conn, fmt.Sprintf(
		`SELECT puballtables, pubinsert, pubupdate, pubdelete, pubtruncate,
		  EXISTS (SELECT FROM pg_publication_tables t WHERE t.pubname = p.pubname AND t.schemaname = %[1]s AND t.tablename = %[2]s),
		  EXISTS (SELECT FROM pg_publication_tables t WHERE t.pubname = p.pubname AND t.schemaname = %[1]s AND t.tablename = %[2]s
		    AND (to_jsonb(t) ->> 'rowfilter' IS NOT NULL OR NOT COALESCE(to_jsonb(t) -> 'attnames', %[3]s) @> %[3]s))
		FROM pg_publication p WHERE pubname = %[4]s`,
		literal(revoke.Table.Schema), literal(revoke.Table.Name), literal(`["sid", "exp"]`)+"::jsonb", literal(name)))
	if err != nil {
		return fmt.Errorf("read publication %s: %w", name, err)
	}
	if len(rows) == 0 {
		return fmt.Errorf("publication %s does not exist: run CREATE PUBLICATION %s FOR TABLES IN SCHEMA public, TABLE %s, "+
			"or on Postgres 14, which publishes no schema, CREATE PUBLICATION %s FOR TABLE with each table the app serves and %s", name, name, revocations, name, revocations)
	}
	for i, label := range []string{"insert", "update", "delete", "truncate"} {
		if string(rows[0][i+1]) != "t" {
			return fmt.Errorf("publication %s does not publish %s", name, label)
		}
	}
	if string(rows[0][0]) != "t" && string(rows[0][5]) != "t" {
		return fmt.Errorf("publication %s does not publish %s, which revokes sessions: run ALTER PUBLICATION %s ADD TABLE %s", name, revocations, name, revocations)
	}
	if string(rows[0][6]) == "t" {
		return fmt.Errorf("publication %s publishes %s with a row filter or without its sid or exp column, so a revocation could go unread: run ALTER PUBLICATION %s DROP TABLE %s, then ALTER PUBLICATION %s ADD TABLE %s", name, revocations, name, revocations, name, revocations)
	}
	return nil
}
