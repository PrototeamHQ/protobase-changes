package decode

import (
	"log/slog"
	"time"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// warnEvery bounds how often the decoder warns of what it cut, so a flood
// of large rows cannot flood the log: the next warning counts the ones left
// out.
const warnEvery = 10 * time.Second

// limiter lets one event through per interval and counts the others.
type limiter struct {
	every time.Duration
	now   func() time.Time
	next  time.Time
	// skipped counts the events held back since the last one let through.
	skipped int
}

func newLimiter(every time.Duration) *limiter {
	return &limiter{every: every, now: time.Now}
}

// allow reports whether an event may go now, and how many were held back
// before it.
func (l *limiter) allow() (ok bool, skipped int) {
	now := l.now()
	if now.Before(l.next) {
		l.skipped++
		return false, 0
	}
	l.next = now.Add(l.every)
	skipped, l.skipped = l.skipped, 0
	return true, skipped
}

// warnRow warns that c, whose rows took size, was cut to its key.
func (d *Decoder) warnRow(tx *change.Transaction, c *change.Change, size int64) {
	ok, skipped := d.warnings.allow()
	if !ok {
		return
	}
	d.log.Warn("a row was larger than max_row_bytes and was cut to its key",
		"table", c.Table.Schema+"."+c.Table.Name, "operation", string(c.Operation), "xid", tx.Xid,
		"bytes", size, "max_row_bytes", d.limits.Row,
		slog.Group("consumers",
			"live", "the live queries of the table end with gap and read again",
			"pull", "a consumer whose token reads the table gets gone and reads again",
			"destinations", "get the change with its key and too_large, and read the row by its key",
			"archive", "keeps the change with only its key, a hole in its history"),
		"warnings_left_out", skipped)
}

// warnOversized warns that tx was cut to its marker.
func (d *Decoder) warnOversized(tx *change.Transaction) {
	ok, skipped := d.warnings.allow()
	if !ok {
		return
	}
	var tables []string
	for _, t := range tx.Oversized.Tables {
		tables = append(tables, t.Table.Schema+"."+t.Table.Name)
	}
	d.log.Warn("a transaction was larger than max_transaction_bytes and was cut to a marker of its tables",
		"xid", tx.Xid, "commit_lsn", tx.CommitLSN.String(), "tables", tables, "changes", tx.Oversized.Changes,
		"bytes", tx.Oversized.Bytes, "max_transaction_bytes", d.limits.Transaction,
		slog.Group("consumers",
			"live", "the live queries of its tables end with gap and read again",
			"pull", "a consumer whose token reads its tables gets gone and reads again",
			"destinations", "get a too_large change of each table, without keys, and read the tables again",
			"archive", "keeps one too_large row for each table, a hole in its history"),
		"warnings_left_out", skipped)
}
