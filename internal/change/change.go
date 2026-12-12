// Package change holds the committed transactions the slot reader produces.
package change

import (
	"time"

	"github.com/jackc/pglogrepl"
)

// Operation is what a row change did.
type Operation string

const (
	Insert   Operation = "insert"
	Update   Operation = "update"
	Delete   Operation = "delete"
	Truncate Operation = "truncate"
)

// ValueKind tells a stated value apart from a null and from a TOASTed value
// that did not change and so was not sent.
type ValueKind uint8

const (
	Text ValueKind = iota
	Null
	Unchanged
)

// Value is one column's value in Postgres' text format.
type Value struct {
	Kind ValueKind
	Text string
}

// Row maps column names to the values the WAL stated for them.
type Row map[string]Value

// OldRowKind says how much of the old row the WAL carried.
type OldRowKind string

const (
	// NoOldRow: the WAL sent no old row, as for an insert, or an update that
	// kept the key under the default replica identity.
	NoOldRow OldRowKind = ""
	// OldKeyOnly: the old row holds only the replica identity key columns.
	OldKeyOnly OldRowKind = "key"
	// OldFull: the old row holds every column, under REPLICA IDENTITY FULL.
	OldFull OldRowKind = "full"
)

// Table names a table by schema and name.
type Table struct {
	Schema string
	Name   string
}

// Column describes one column of a table as the WAL stated it at a change.
type Column struct {
	Name string
	// Type is the column's type OID, and Modifier its type modifier, such as
	// the length of a varchar, or -1 for none.
	Type     uint32
	Modifier int32
	// Key marks a column of the key: the replica identity key, or under
	// REPLICA IDENTITY FULL the table's primary key.
	Key bool
}

// Change is one row change, or one truncate of one table.
type Change struct {
	Table     Table
	Operation Operation
	// Columns are the table's columns at this change, in table order. Changes
	// under the same table definition share the slice.
	Columns []Column
	// Key holds the key columns: those of the replica identity key, or under
	// REPLICA IDENTITY FULL, whose WAL names no key, those of the table's
	// primary key as the catalogue holds it when the table's definition
	// arrives. It is empty for a truncate and for a table under FULL
	// identity without a primary key.
	Key        Row
	OldRowKind OldRowKind
	OldRow     Row
	NewRow     Row
	// Cascade and RestartIdentity are the options of a truncate.
	Cascade         bool
	RestartIdentity bool
	// TooLarge marks a change whose rows took more than the service holds
	// of one: it keeps only Key, OldRow where it is only the key, and the
	// key columns of NewRow.
	TooLarge bool
}

// Message is a transactional logical message the app emitted with a known
// prefix, such as the actor or a schema change.
type Message struct {
	Prefix  string
	Content []byte
	// Position is the number of the transaction's changes before it.
	Position int
}

// Transaction is one committed transaction.
type Transaction struct {
	Xid        uint32
	CommitLSN  pglogrepl.LSN
	EndLSN     pglogrepl.LSN
	CommitTime time.Time
	Changes    []Change
	Messages   []Message
	// Oversized is set for a transaction larger than the service holds of
	// one: then Changes and Messages hold only what is always kept.
	Oversized *Oversized
	// Cut lists the tables it holds only keys of the changes of, once each:
	// those of its changes cut to their keys and of its marker.
	Cut []Table
	// Size is about the memory its changes and messages take, and its
	// MarkerSize.
	Size int64
}

// Oversized is what is kept of a transaction larger than the service holds
// of one, besides the changes and messages it always keeps.
type Oversized struct {
	// Tables are the tables it changed, in the order it first changed them,
	// each with its columns at that first change.
	Tables []TableColumns
	// Changes counts its row changes and truncates, and Bytes is about the
	// memory they would have taken.
	Changes int
	Bytes   int64
}

// TableColumns is a table with its columns.
type TableColumns struct {
	Table   Table
	Columns []Column
}

// Count is the number of row changes and truncates of tx, those that are not
// kept of an oversized one included.
func (tx *Transaction) Count() int {
	if tx.Oversized != nil {
		return len(tx.Changes) + tx.Oversized.Changes
	}
	return len(tx.Changes)
}
