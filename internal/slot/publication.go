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
// tables, revoke.Table among them: the service reads every revocation from
// the stream.
func CheckPublication(ctx context.Context, conn *pgconn.PgConn, name string) error {
	revocations := revoke.Table.Schema + "." + revoke.Table.Name
	rows, err := query(ctx, conn, fmt.Sprintf(
		`SELECT puballtables, pubinsert, pubupdate, pubdelete, pubtruncate,
		  EXISTS (SELECT FROM pg_publication_tables t WHERE t.pubname = p.pubname AND t.schemaname = %s AND t.tablename = %s)
		FROM pg_publication p WHERE pubname = %s`,
		literal(revoke.Table.Schema), literal(revoke.Table.Name), literal(name)))
	if err != nil {
		return fmt.Errorf("read publication %s: %w", name, err)
	}
	if len(rows) == 0 {
		return fmt.Errorf("publication %s does not exist: run CREATE PUBLICATION %s FOR TABLES IN SCHEMA public, TABLE %s", name, name, revocations)
	}
	for i, label := range []string{"insert", "update", "delete", "truncate"} {
		if string(rows[0][i+1]) != "t" {
			return fmt.Errorf("publication %s does not publish %s", name, label)
		}
	}
	if string(rows[0][0]) != "t" && string(rows[0][5]) != "t" {
		return fmt.Errorf("publication %s does not publish %s, which revokes sessions: run ALTER PUBLICATION %s ADD TABLE %s", name, revocations, name, revocations)
	}
	return nil
}
