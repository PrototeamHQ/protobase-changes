package decode

import (
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

func relation(identity uint8) *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID: 7, Namespace: "public", RelationName: "messages", ReplicaIdentity: identity,
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", Flags: 1, DataType: 23, TypeModifier: -1},
			{Name: "body", DataType: 25, TypeModifier: -1},
			{Name: "note", DataType: 1043, TypeModifier: 104},
		},
	}
}

func tuple(cols ...*pglogrepl.TupleDataColumn) *pglogrepl.TupleData {
	return &pglogrepl.TupleData{ColumnNum: uint16(len(cols)), Columns: cols}
}

func text(s string) *pglogrepl.TupleDataColumn {
	return &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeText, Data: []byte(s)}
}

var (
	null      = &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeNull}
	unchanged = &pglogrepl.TupleDataColumn{DataType: pglogrepl.TupleDataTypeToast}
)

func v(s string) change.Value { return change.Value{Kind: change.Text, Text: s} }

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// noPrimaryKey is the catalogue of a database whose tables have no primary key.
func noPrimaryKey(uint32) ([]string, error) { return nil, nil }

func feed(t *testing.T, msgs ...pglogrepl.Message) []*change.Transaction {
	t.Helper()
	return feedWith(t, noPrimaryKey, msgs...)
}

func feedWith(t *testing.T, primaryKey PrimaryKey, msgs ...pglogrepl.Message) []*change.Transaction {
	t.Helper()
	d := New(quiet, unlimited, primaryKey)
	var txs []*change.Transaction
	for _, m := range msgs {
		tx, err := d.Decode(m)
		if err != nil {
			t.Fatal(err)
		}
		if tx != nil {
			txs = append(txs, tx)
		}
	}
	return txs
}

var commitTime = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

func begin() *pglogrepl.BeginMessage {
	return &pglogrepl.BeginMessage{Xid: 42, FinalLSN: 100, CommitTime: commitTime}
}

func commit() *pglogrepl.CommitMessage {
	return &pglogrepl.CommitMessage{CommitLSN: 100, TransactionEndLSN: 120, CommitTime: commitTime}
}

func TestDecodesATransaction(t *testing.T) {
	txs := feed(t,
		relation('d'),
		begin(),
		&pglogrepl.LogicalDecodingMessage{Transactional: true, Prefix: "protobase_actor", Content: []byte(`{"sub":"u42"}`)},
		&pglogrepl.LogicalDecodingMessage{Transactional: true, Prefix: "other_tool", Content: []byte("x")},
		&pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple(text("1"), text("hi"), null)},
		&pglogrepl.LogicalDecodingMessage{Transactional: true, Prefix: "protobase_schema", Content: []byte(`{"rename":"x"}`)},
		&pglogrepl.UpdateMessage{RelationID: 7, NewTuple: tuple(text("1"), text("hey"), unchanged)},
		&pglogrepl.UpdateMessage{RelationID: 7, OldTupleType: 'K', OldTuple: tuple(text("1"), null, null), NewTuple: tuple(text("2"), text("hey"), null)},
		&pglogrepl.DeleteMessage{RelationID: 7, OldTupleType: 'K', OldTuple: tuple(text("2"), null, null)},
		&pglogrepl.TruncateMessage{RelationNum: 1, Option: pglogrepl.TruncateOptionCascade, RelationIDs: []uint32{7}},
		commit(),
	)
	if len(txs) != 1 {
		t.Fatalf("got %d transactions, want 1", len(txs))
	}
	tx := txs[0]
	if tx.Xid != 42 || tx.CommitLSN != 100 || tx.EndLSN != 120 || !tx.CommitTime.Equal(commitTime) {
		t.Fatalf("transaction header %+v", tx)
	}
	table := change.Table{Schema: "public", Name: "messages"}
	cols := []change.Column{
		{Name: "id", Type: 23, Modifier: -1, Key: true},
		{Name: "body", Type: 25, Modifier: -1},
		{Name: "note", Type: 1043, Modifier: 104},
	}
	want := []change.Change{
		{Table: table, Operation: change.Insert, Columns: cols, Key: change.Row{"id": v("1")},
			NewRow: change.Row{"id": v("1"), "body": v("hi"), "note": {Kind: change.Null}}},
		{Table: table, Operation: change.Update, Columns: cols, Key: change.Row{"id": v("1")},
			NewRow: change.Row{"id": v("1"), "body": v("hey"), "note": {Kind: change.Unchanged}}},
		{Table: table, Operation: change.Update, Columns: cols, Key: change.Row{"id": v("1")},
			OldRowKind: change.OldKeyOnly, OldRow: change.Row{"id": v("1")},
			NewRow: change.Row{"id": v("2"), "body": v("hey"), "note": {Kind: change.Null}}},
		{Table: table, Operation: change.Delete, Columns: cols, Key: change.Row{"id": v("2")},
			OldRowKind: change.OldKeyOnly, OldRow: change.Row{"id": v("2")}},
		{Table: table, Operation: change.Truncate, Columns: cols, Cascade: true},
	}
	if !reflect.DeepEqual(tx.Changes, want) {
		t.Fatalf("changes\n got %+v\nwant %+v", tx.Changes, want)
	}
	wantMessages := []change.Message{
		{Prefix: "protobase_actor", Content: []byte(`{"sub":"u42"}`), Position: 0},
		{Prefix: "protobase_schema", Content: []byte(`{"rename":"x"}`), Position: 1},
	}
	if !reflect.DeepEqual(tx.Messages, wantMessages) {
		t.Fatalf("messages\n got %+v\nwant %+v", tx.Messages, wantMessages)
	}
}

// fullRelation is relation under REPLICA IDENTITY FULL, where pgoutput flags
// every column.
func fullRelation() *pglogrepl.RelationMessage {
	rel := relation('f')
	for _, c := range rel.Columns {
		c.Flags = 1
	}
	return rel
}

func TestFullReplicaIdentityKeysByThePrimaryKey(t *testing.T) {
	var asked []uint32
	primaryKey := func(id uint32) ([]string, error) {
		asked = append(asked, id)
		return []string{"id"}, nil
	}
	txs := feedWith(t, primaryKey, fullRelation(), begin(),
		&pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple(text("1"), text("hi"), null)},
		&pglogrepl.UpdateMessage{RelationID: 7, OldTupleType: 'O', OldTuple: tuple(text("1"), text("hi"), null),
			NewTuple: tuple(text("1"), text("hey"), null)},
		&pglogrepl.UpdateMessage{RelationID: 7, OldTupleType: 'O', OldTuple: tuple(text("1"), text("hey"), null),
			NewTuple: tuple(text("2"), text("hey"), null)},
		&pglogrepl.DeleteMessage{RelationID: 7, OldTupleType: 'O', OldTuple: tuple(text("2"), text("hey"), null)},
		commit())
	if !reflect.DeepEqual(asked, []uint32{7}) {
		t.Fatalf("asked the primary key of %v, want [7] once", asked)
	}
	table := change.Table{Schema: "public", Name: "messages"}
	cols := []change.Column{
		{Name: "id", Type: 23, Modifier: -1, Key: true},
		{Name: "body", Type: 25, Modifier: -1},
		{Name: "note", Type: 1043, Modifier: 104},
	}
	nul := change.Value{Kind: change.Null}
	want := []change.Change{
		{Table: table, Operation: change.Insert, Columns: cols, Key: change.Row{"id": v("1")},
			NewRow: change.Row{"id": v("1"), "body": v("hi"), "note": nul}},
		{Table: table, Operation: change.Update, Columns: cols, Key: change.Row{"id": v("1")},
			OldRowKind: change.OldFull, OldRow: change.Row{"id": v("1"), "body": v("hi"), "note": nul},
			NewRow: change.Row{"id": v("1"), "body": v("hey"), "note": nul}},
		// A key change is keyed by the old row, as under the default identity.
		{Table: table, Operation: change.Update, Columns: cols, Key: change.Row{"id": v("1")},
			OldRowKind: change.OldFull, OldRow: change.Row{"id": v("1"), "body": v("hey"), "note": nul},
			NewRow: change.Row{"id": v("2"), "body": v("hey"), "note": nul}},
		{Table: table, Operation: change.Delete, Columns: cols, Key: change.Row{"id": v("2")},
			OldRowKind: change.OldFull, OldRow: change.Row{"id": v("2"), "body": v("hey"), "note": nul}},
	}
	if !reflect.DeepEqual(txs[0].Changes, want) {
		t.Fatalf("changes\n got %+v\nwant %+v", txs[0].Changes, want)
	}
}

func TestFullReplicaIdentityReadsThePrimaryKeyOfEachDefinition(t *testing.T) {
	keys := [][]string{{"id"}, {"id", "body"}}
	primaryKey := func(uint32) ([]string, error) {
		k := keys[0]
		keys = keys[1:]
		return k, nil
	}
	insert := &pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple(text("1"), text("hi"), null)}
	txs := feedWith(t, primaryKey, fullRelation(), begin(), insert, commit(), fullRelation(), begin(), insert, commit())
	if got := txs[0].Changes[0].Key; !reflect.DeepEqual(got, change.Row{"id": v("1")}) {
		t.Fatalf("first key %v", got)
	}
	if got := txs[1].Changes[0].Key; !reflect.DeepEqual(got, change.Row{"id": v("1"), "body": v("hi")}) {
		t.Fatalf("key after the new definition %v", got)
	}
}

func TestFullReplicaIdentityWithoutPrimaryKeyHasNoKey(t *testing.T) {
	txs := feed(t, fullRelation(), begin(),
		&pglogrepl.DeleteMessage{RelationID: 7, OldTupleType: 'O', OldTuple: tuple(text("3"), text("bye"), null)},
		commit())
	c := txs[0].Changes[0]
	if c.Key != nil || c.OldRowKind != change.OldFull || len(c.OldRow) != 3 {
		t.Fatalf("change %+v", c)
	}
	for _, col := range c.Columns {
		if col.Key {
			t.Fatalf("column %s is a key column of a table without a primary key", col.Name)
		}
	}
}

func TestFullReplicaIdentityWithAPrimaryKeyAheadOfTheDefinitionHasNoKey(t *testing.T) {
	// The catalogue already holds the rename of id to message_id.
	primaryKey := func(uint32) ([]string, error) { return []string{"message_id"}, nil }
	txs := feedWith(t, primaryKey, fullRelation(), begin(),
		&pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple(text("1"), text("hi"), null)},
		commit())
	c := txs[0].Changes[0]
	if c.Key != nil {
		t.Fatalf("key %v from a primary key the definition does not hold", c.Key)
	}
	for _, col := range c.Columns {
		if col.Key {
			t.Fatalf("column %s is a key column", col.Name)
		}
	}
}

func TestDefaultReplicaIdentityLeavesTheCatalogue(t *testing.T) {
	primaryKey := func(uint32) ([]string, error) {
		t.Fatal("read the primary key under the default replica identity")
		return nil, nil
	}
	feedWith(t, primaryKey, relation('d'))
}

func TestFailsWhenThePrimaryKeyCannotBeRead(t *testing.T) {
	d := New(quiet, unlimited, func(uint32) ([]string, error) { return nil, errors.New("connection refused") })
	if _, err := d.Decode(fullRelation()); err == nil {
		t.Fatal("decoded a relation whose primary key could not be read")
	}
}

func TestIgnoresNonTransactionalMessages(t *testing.T) {
	txs := feed(t, &pglogrepl.LogicalDecodingMessage{Prefix: "protobase_actor", Content: []byte("x")})
	if len(txs) != 0 {
		t.Fatalf("got %d transactions", len(txs))
	}
}

func TestRefusesChangesOutsideATransaction(t *testing.T) {
	d := New(quiet, unlimited, noPrimaryKey)
	if _, err := d.Decode(relation('d')); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Decode(&pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple(text("1"), null, null)}); err == nil {
		t.Fatal("insert outside a transaction decoded")
	}
	if _, err := d.Decode(commit()); err == nil {
		t.Fatal("commit outside a transaction decoded")
	}
}

func TestRefusesUnknownRelations(t *testing.T) {
	d := New(quiet, unlimited, noPrimaryKey)
	if _, err := d.Decode(begin()); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Decode(&pglogrepl.DeleteMessage{RelationID: 9}); err == nil {
		t.Fatal("delete of an unknown relation decoded")
	}
}

func TestOpenFromBeginToCommit(t *testing.T) {
	d := New(quiet, unlimited, noPrimaryKey)
	steps := []struct {
		msg  pglogrepl.Message
		open bool
	}{{begin(), true}, {commit(), false}}
	if d.Open() {
		t.Fatal("open before a begin")
	}
	for i, s := range steps {
		if _, err := d.Decode(s.msg); err != nil {
			t.Fatal(err)
		}
		if d.Open() != s.open {
			t.Fatalf("step %d: open %v", i, d.Open())
		}
	}
}

// unlimited holds every row and transaction whole.
var unlimited = Limits{Row: 1 << 62, Transaction: 1 << 62}
