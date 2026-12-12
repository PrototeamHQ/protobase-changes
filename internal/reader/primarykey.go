package reader

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// primaryKeys reads tables' primary key columns from the catalogue. The
// replication connection carries the stream, so it queries over a connection
// of its own, opened when first needed: only tables under REPLICA IDENTITY
// FULL ask.
type primaryKeys struct {
	url  string
	conn *pgx.Conn
}

// columns returns the names of the primary key columns of the table with
// OID relationID, or none when it has no primary key or no longer exists.
// Columns an INCLUDE clause adds to the index are not part of the key.
func (p *primaryKeys) columns(ctx context.Context, relationID uint32) ([]string, error) {
	if p.conn == nil {
		conn, err := pgx.Connect(ctx, p.url)
		if err != nil {
			return nil, fmt.Errorf("connect to read primary keys: %w", err)
		}
		p.conn = conn
	}
	rows, err := p.conn.Query(ctx, `
		SELECT a.attname FROM pg_index i
		CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k (attnum, position)
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
		WHERE i.indrelid = $1 AND i.indisprimary AND k.position <= i.indnkeyatts
		ORDER BY k.position`, relationID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (p *primaryKeys) close() {
	if p.conn != nil {
		p.conn.Close(context.Background())
	}
}
