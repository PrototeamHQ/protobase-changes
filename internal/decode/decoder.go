// Package decode turns pgoutput messages into committed transactions.
package decode

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// MessagePrefix starts the prefix of every logical message the reader keeps,
// such as protobase_actor and protobase_schema.
const MessagePrefix = "protobase_"

// SchemaPrefix is the prefix of the messages that announce a schema change,
// such as a column rename the archive follows.
const SchemaPrefix = "protobase_schema"

// PrimaryKey returns the names of a table's primary key columns, read from
// the catalogue by the table's OID, or none for a table without one.
type PrimaryKey func(relationID uint32) ([]string, error)

// Decoder follows one pgoutput stream. It is not safe for concurrent use.
type Decoder struct {
	log        *slog.Logger
	limits     Limits
	primaryKey PrimaryKey
	relations  map[uint32]relationDef
	open       *change.Transaction
	// cutAway is about the memory the open transaction's changes cut to
	// their keys gave up, which its marker counts if it overflows.
	cutAway  int64
	warnings *limiter
}

// relationDef is a table definition with the columns every change under it
// shares, and the names of its key columns: nil for a table without a key.
type relationDef struct {
	*pglogrepl.RelationMessage
	columns []change.Column
	key     []string
}

func New(log *slog.Logger, limits Limits, primaryKey PrimaryKey) *Decoder {
	return &Decoder{log: log, limits: limits, primaryKey: primaryKey, relations: map[uint32]relationDef{}, warnings: newLimiter(warnEvery)}
}

// Open reports whether a transaction has begun and not yet committed.
func (d *Decoder) Open() bool { return d.open != nil }

// Decode takes the next message of the stream and returns the transaction it
// commits, or nil while a transaction is still open.
func (d *Decoder) Decode(msg pglogrepl.Message) (*change.Transaction, error) {
	switch m := msg.(type) {
	case *pglogrepl.RelationMessage:
		return nil, d.relation(m)
	case *pglogrepl.BeginMessage:
		if d.open != nil {
			return nil, fmt.Errorf("begin of transaction %d inside transaction %d", m.Xid, d.open.Xid)
		}
		d.open = &change.Transaction{Xid: m.Xid, CommitLSN: m.FinalLSN, CommitTime: m.CommitTime}
		d.cutAway = 0
		return nil, nil
	case *pglogrepl.CommitMessage:
		return d.commit(m)
	case *pglogrepl.LogicalDecodingMessage:
		return nil, d.message(m)
	case *pglogrepl.InsertMessage:
		return nil, d.insert(m)
	case *pglogrepl.UpdateMessage:
		return nil, d.update(m)
	case *pglogrepl.DeleteMessage:
		return nil, d.delete(m)
	case *pglogrepl.TruncateMessage:
		return nil, d.truncate(m)
	case *pglogrepl.TypeMessage, *pglogrepl.OriginMessage:
		// Values arrive in text format, so type and origin details add nothing.
		return nil, nil
	}
	// Streamed in-progress transactions are never requested.
	return nil, fmt.Errorf("unexpected pgoutput message %s", msg.Type())
}

// relation keeps a table definition until pgoutput sends the next one, which
// it does again after the table changes.
func (d *Decoder) relation(m *pglogrepl.RelationMessage) error {
	names, err := d.keyColumns(m)
	if err != nil {
		return err
	}
	d.relations[m.RelationID] = relationDef{RelationMessage: m, columns: columns(m, names), key: names}
	return nil
}

// keyColumns names the columns that identify a row of the table. Under
// REPLICA IDENTITY FULL pgoutput flags every column, so the key is the
// table's primary key as the catalogue holds it now; a table without one has
// no key there. The catalogue may already be ahead of the definition, such as
// after a rename of a key column: then the table has no key either, rather
// than an incomplete one, until pgoutput sends the definition that follows.
func (d *Decoder) keyColumns(m *pglogrepl.RelationMessage) ([]string, error) {
	if m.ReplicaIdentity != identityFull {
		return flaggedKey(m), nil
	}
	names, err := d.primaryKey(m.RelationID)
	if err != nil {
		return nil, fmt.Errorf("primary key of %s.%s: %w", m.Namespace, m.RelationName, err)
	}
	if len(names) == 0 {
		return nil, nil
	}
	for _, name := range names {
		if !slices.ContainsFunc(m.Columns, func(c *pglogrepl.RelationMessageColumn) bool { return c.Name == name }) {
			return nil, nil
		}
	}
	return names, nil
}

func (d *Decoder) commit(m *pglogrepl.CommitMessage) (*change.Transaction, error) {
	if d.open == nil {
		return nil, fmt.Errorf("commit at %s outside a transaction", m.CommitLSN)
	}
	tx := d.open
	d.open = nil
	tx.CommitLSN = m.CommitLSN
	tx.EndLSN = m.TransactionEndLSN
	tx.CommitTime = m.CommitTime
	if tx.Oversized != nil {
		d.warnOversized(tx)
	}
	tx.Cut = cutTables(tx)
	tx.Size += tx.MarkerSize()
	return tx, nil
}

func (d *Decoder) message(m *pglogrepl.LogicalDecodingMessage) error {
	if !strings.HasPrefix(m.Prefix, MessagePrefix) {
		return nil
	}
	if !m.Transactional {
		// It arrives even when its transaction rolls back, so it cannot be attached.
		d.log.Warn("ignored a non-transactional logical message", "prefix", m.Prefix, "lsn", m.LSN.String())
		return nil
	}
	tx, err := d.transaction("message " + m.Prefix)
	if err != nil {
		return err
	}
	content := append([]byte(nil), m.Content...)
	d.addMessage(tx, change.Message{Prefix: m.Prefix, Content: content, Position: len(tx.Changes)})
	return nil
}

func (d *Decoder) insert(m *pglogrepl.InsertMessage) error {
	rel, tx, err := d.target(m.RelationID, "insert")
	if err != nil {
		return err
	}
	newRow := row(rel.RelationMessage, m.Tuple, false)
	d.add(tx, change.Change{
		Table: table(rel.RelationMessage), Operation: change.Insert, Columns: rel.columns, Key: key(rel, newRow), NewRow: newRow,
	})
	return nil
}

func (d *Decoder) update(m *pglogrepl.UpdateMessage) error {
	rel, tx, err := d.target(m.RelationID, "update")
	if err != nil {
		return err
	}
	c := change.Change{Table: table(rel.RelationMessage), Operation: change.Update, Columns: rel.columns, NewRow: row(rel.RelationMessage, m.NewTuple, false)}
	c.OldRowKind, c.OldRow = oldRow(rel.RelationMessage, m.OldTupleType, m.OldTuple)
	c.Key = key(rel, c.NewRow)
	if c.OldRowKind != change.NoOldRow {
		c.Key = key(rel, c.OldRow)
	}
	d.add(tx, c)
	return nil
}

func (d *Decoder) delete(m *pglogrepl.DeleteMessage) error {
	rel, tx, err := d.target(m.RelationID, "delete")
	if err != nil {
		return err
	}
	c := change.Change{Table: table(rel.RelationMessage), Operation: change.Delete, Columns: rel.columns}
	c.OldRowKind, c.OldRow = oldRow(rel.RelationMessage, m.OldTupleType, m.OldTuple)
	c.Key = key(rel, c.OldRow)
	d.add(tx, c)
	return nil
}

func (d *Decoder) truncate(m *pglogrepl.TruncateMessage) error {
	tx, err := d.transaction("truncate")
	if err != nil {
		return err
	}
	for _, id := range m.RelationIDs {
		rel, ok := d.relations[id]
		if !ok {
			return fmt.Errorf("truncate of unknown relation %d", id)
		}
		d.add(tx, change.Change{
			Table:           table(rel.RelationMessage),
			Operation:       change.Truncate,
			Columns:         rel.columns,
			Cascade:         m.Option&pglogrepl.TruncateOptionCascade != 0,
			RestartIdentity: m.Option&pglogrepl.TruncateOptionRestartIdentity != 0,
		})
	}
	return nil
}

func (d *Decoder) transaction(what string) (*change.Transaction, error) {
	if d.open == nil {
		return nil, fmt.Errorf("%s outside a transaction", what)
	}
	return d.open, nil
}

func (d *Decoder) target(relationID uint32, what string) (relationDef, *change.Transaction, error) {
	tx, err := d.transaction(what)
	if err != nil {
		return relationDef{}, nil, err
	}
	rel, ok := d.relations[relationID]
	if !ok {
		return relationDef{}, nil, fmt.Errorf("%s of unknown relation %d", what, relationID)
	}
	return rel, tx, nil
}
