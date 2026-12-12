package archive

import (
	"testing"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

func TestTheArchiveRecordsWhatWasTooLargeToHoldAsAHole(t *testing.T) {
	cat := devCatalog(t)
	cols := []change.Column{col("id", oidInt4, true), col("body", oidText, false)}
	now := time.Now().UTC()
	cut := change.Change{Table: messages, Operation: change.Update, Columns: cols, Key: change.Row{"id": text("1")},
		NewRow: change.Row{"id": text("1")}, TooLarge: true}
	oversized := tx(200, now, nil)
	oversized.Oversized = &change.Oversized{Tables: []change.TableColumns{{Table: messages, Columns: cols}}, Changes: 1000000}
	commitSegment(t, cat, tx(100, now, []change.Change{insert(cols, "1", "hi"), cut}), oversized, tx(300, now, []change.Change{insert(cols, "2", "after")}))

	rows := archivedRows(t, cat)
	if len(rows) != 4 {
		t.Fatalf("got %d rows: %v", len(rows), rows)
	}
	if rows[1]["operation"] != "too_large" || rows[1]["key"].(map[string]any)["id"] != float64(1) || rows[1]["new"].(map[string]any)["body"] != nil {
		t.Errorf("the row cut to its key is %v", rows[1])
	}
	if rows[2]["operation"] != "too_large" || rows[2]["commit_lsn"] != float64(200) || rows[2]["key"] != nil || rows[2]["new"] != nil {
		t.Errorf("the row of the oversized transaction is %v", rows[2])
	}
	if rows[3]["operation"] != "insert" {
		t.Errorf("the change after the hole is %v", rows[3])
	}
}

func TestASegmentCountsTheRowsAnOversizedTransactionLeaves(t *testing.T) {
	var s segment
	s.add(&change.Transaction{Oversized: &change.Oversized{Tables: []change.TableColumns{
		{Table: change.Table{Schema: "public", Name: "messages"}}, {Table: change.Table{Schema: "public", Name: "notes"}},
	}}}, time.Now())
	if s.bytes != 2*changeOverhead {
		t.Fatalf("segment bytes %d, want two rows' worth", s.bytes)
	}
}
