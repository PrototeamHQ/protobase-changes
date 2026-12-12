package decode

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// revocations is relation 8, changes.revocations, always kept whole.
func revocations() *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{
		RelationID: 8, Namespace: "changes", RelationName: "revocations", ReplicaIdentity: 'f',
		Columns: []*pglogrepl.RelationMessageColumn{{Name: "sid", Flags: 1, DataType: 25}, {Name: "exp", Flags: 1, DataType: 20}},
	}
}

var limited = Limits{
	Row: 2000, Transaction: 5000,
	KeptTables:   []change.Table{{Schema: "changes", Name: "revocations"}},
	KeptPrefixes: []string{SchemaPrefix},
}

// decodeLimited decodes msgs under limited, and returns the transactions
// and the warnings logged.
func decodeLimited(t *testing.T, msgs ...pglogrepl.Message) ([]*change.Transaction, []map[string]any) {
	t.Helper()
	var logged bytes.Buffer
	d := New(slog.New(slog.NewJSONHandler(&logged, nil)), limited, noPrimaryKey)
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
	var warnings []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		if line == "" {
			continue
		}
		var w map[string]any
		if err := json.Unmarshal([]byte(line), &w); err != nil {
			t.Fatal(err)
		}
		warnings = append(warnings, w)
	}
	return txs, warnings
}

func insert(id, body string) *pglogrepl.InsertMessage {
	return &pglogrepl.InsertMessage{RelationID: 7, Tuple: tuple(text(id), text(body), null)}
}

func TestARowPastItsLimitKeepsOnlyItsKey(t *testing.T) {
	txs, warnings := decodeLimited(t, relation('d'), begin(),
		insert("1", "small"),
		&pglogrepl.UpdateMessage{RelationID: 7, OldTupleType: 'K', OldTuple: tuple(text("1"), null, null), NewTuple: tuple(text("1"), text(strings.Repeat("x", 3000)), null)},
		&pglogrepl.TruncateMessage{RelationNum: 1, RelationIDs: []uint32{7}},
		commit())
	cs := txs[0].Changes
	if cs[0].TooLarge || cs[0].NewRow == nil {
		t.Fatalf("the small row was cut: %+v", cs[0])
	}
	big := cs[1]
	keyOnly := change.Row{"id": v("1")}
	if !big.TooLarge || !reflect.DeepEqual(big.NewRow, keyOnly) || !reflect.DeepEqual(big.OldRow, keyOnly) || big.OldRowKind != change.OldKeyOnly ||
		!reflect.DeepEqual(big.Key, keyOnly) || big.Operation != change.Update {
		t.Fatalf("the large row is %+v, want only its keys", big)
	}
	if cs[2].Operation != change.Truncate || cs[2].TooLarge {
		t.Fatalf("truncate %+v", cs[2])
	}
	if cut := txs[0].Cut; len(cut) != 1 || cut[0].Name != "messages" {
		t.Fatalf("cut tables %v", cut)
	}
	if len(warnings) != 1 || warnings[0]["table"] != "public.messages" || warnings[0]["max_row_bytes"] != float64(2000) || warnings[0]["consumers"] == nil {
		t.Fatalf("warnings %v", warnings)
	}
}

func TestATransactionPastItsLimitKeepsOnlyItsMarkerAndWhatIsAlwaysKept(t *testing.T) {
	msgs := []pglogrepl.Message{relation('d'), revocations(), begin(),
		&pglogrepl.LogicalDecodingMessage{Transactional: true, Prefix: "protobase_actor", Content: []byte(`{"sub":"u1"}`)},
		&pglogrepl.InsertMessage{RelationID: 8, Tuple: tuple(text("s1"), text("99"))},
	}
	for i := range 20 {
		msgs = append(msgs, insert(string(rune('a'+i)), strings.Repeat("b", 100)))
		if i == 3 {
			msgs = append(msgs, &pglogrepl.LogicalDecodingMessage{Transactional: true, Prefix: SchemaPrefix, Content: []byte(`{"rename":null}`)})
		}
	}
	msgs = append(msgs, &pglogrepl.InsertMessage{RelationID: 8, Tuple: tuple(text("s2"), text("99"))}, commit())
	txs, warnings := decodeLimited(t, msgs...)
	tx := txs[0]
	o := tx.Oversized
	if o == nil || o.Changes != 20 || len(o.Tables) != 1 || o.Tables[0].Table.Name != "messages" || len(o.Tables[0].Columns) != 3 {
		t.Fatalf("marker %+v", o)
	}
	if len(tx.Changes) != 2 || tx.Changes[0].NewRow["sid"].Text != "s1" || tx.Changes[1].NewRow["sid"].Text != "s2" {
		t.Fatalf("kept changes %+v, want both revocations", tx.Changes)
	}
	// The schema message came after the first revocation and the first four messages rows.
	if len(tx.Messages) != 1 || tx.Messages[0].Prefix != SchemaPrefix || tx.Messages[0].Position != 1 {
		t.Fatalf("kept messages %+v", tx.Messages)
	}
	if len(tx.Cut) != 1 || tx.Cut[0].Name != "messages" {
		t.Fatalf("cut tables %v", tx.Cut)
	}
	kept := tx.Changes[0].Size() + tx.Changes[1].Size() + tx.Messages[0].Size()
	if tx.Count() != 22 || tx.Size != kept+tx.MarkerSize() || o.Bytes < 20*600 {
		t.Fatalf("count %d, size %d, marker bytes %d", tx.Count(), tx.Size, o.Bytes)
	}
	if len(warnings) != 1 || warnings[0]["changes"] != float64(20) || warnings[0]["max_transaction_bytes"] != float64(5000) {
		t.Fatalf("warnings %v", warnings)
	}
}

func TestTheMarkerCountsARowCutToItsKeyAtItsSizeBeforeTheCut(t *testing.T) {
	big := insert("z", strings.Repeat("x", 3000))
	var small []pglogrepl.Message
	for i := range 10 {
		small = append(small, insert(string(rune('a'+i)), strings.Repeat("b", 100)))
	}
	bytes := map[string]int64{}
	for name, rows := range map[string][]pglogrepl.Message{
		"cut first": append([]pglogrepl.Message{big}, small...),
		"cut last":  append(append([]pglogrepl.Message{}, small...), big),
	} {
		txs, _ := decodeLimited(t, append(append([]pglogrepl.Message{relation('d'), begin()}, rows...), commit())...)
		if txs[0].Oversized == nil {
			t.Fatalf("%s: not oversized", name)
		}
		bytes[name] = txs[0].Oversized.Bytes
	}
	if bytes["cut first"] != bytes["cut last"] || bytes["cut first"] < 3000 {
		t.Fatalf("marker bytes %v, want the same whatever the order, the large row's 3,000 included", bytes)
	}
}

func TestARowOfReplicaIdentityFullCutToItsKeyKeepsNothing(t *testing.T) {
	rel := relation('f')
	for _, c := range rel.Columns {
		c.Flags = 1
	}
	txs, _ := decodeLimited(t, rel, begin(),
		&pglogrepl.DeleteMessage{RelationID: 7, OldTupleType: 'O', OldTuple: tuple(text("3"), text(strings.Repeat("x", 3000)), null)},
		commit())
	c := txs[0].Changes[0]
	if !c.TooLarge || c.Key != nil || c.OldRow != nil || c.NewRow != nil || c.OldRowKind != change.NoOldRow {
		t.Fatalf("change %+v, want no rows: the table has no key", c)
	}
}

func TestWarningsComeAtMostOncePerIntervalAndCountTheOnesLeftOut(t *testing.T) {
	l := newLimiter(10 * time.Second)
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	if ok, _ := l.allow(); !ok {
		t.Fatal("the first warning was held back")
	}
	for range 5 {
		if ok, _ := l.allow(); ok {
			t.Fatal("a warning within the interval went")
		}
	}
	now = now.Add(10 * time.Second)
	if ok, skipped := l.allow(); !ok || skipped != 5 {
		t.Fatalf("after the interval: %v, %d left out, want 5", ok, skipped)
	}
}
