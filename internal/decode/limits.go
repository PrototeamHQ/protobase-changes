package decode

import (
	"slices"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
)

// Limits bound what the decoder holds of one row and of one transaction, by
// change.Size, so that no change of the app can take more of the process.
type Limits struct {
	// Row bounds the rows of one change: past it, the change keeps only its
	// key and is marked TooLarge.
	Row int64
	// Transaction bounds one transaction: past it, the transaction keeps
	// only its Oversized marker and what is always kept.
	Transaction int64
	// KeptTables are the tables whose changes are always kept whole, such
	// as the revocations, which the service must never miss.
	KeptTables []change.Table
	// KeptPrefixes are the message prefixes always kept, such as schema
	// changes, which the archive must never miss.
	KeptPrefixes []string
}

// add takes c into tx within the limits.
func (d *Decoder) add(tx *change.Transaction, c change.Change) {
	kept := slices.Contains(d.limits.KeptTables, c.Table)
	size := c.Size()
	if !kept && size > d.limits.Row {
		cut(&c)
		d.warnRow(tx, &c, size)
		d.cutAway += size - c.Size()
	}
	if tx.Oversized != nil && !kept {
		note(tx.Oversized, &c, size)
		return
	}
	tx.Changes = append(tx.Changes, c)
	tx.Size += c.Size()
	if tx.Oversized == nil && tx.Size > d.limits.Transaction {
		d.oversize(tx)
	}
}

// addMessage takes m into tx within the limits.
func (d *Decoder) addMessage(tx *change.Transaction, m change.Message) {
	if tx.Oversized != nil && !slices.Contains(d.limits.KeptPrefixes, m.Prefix) {
		tx.Oversized.Bytes += m.Size()
		return
	}
	tx.Messages = append(tx.Messages, m)
	tx.Size += m.Size()
	if tx.Oversized == nil && tx.Size > d.limits.Transaction {
		d.oversize(tx)
	}
}

// oversize turns tx into its marker: it keeps only the changes of the kept
// tables and the messages of the kept prefixes, each message where it was
// among the changes kept. The marker counts the changes cut to their keys
// so far at their size before the cut, as it counts those cut later.
func (d *Decoder) oversize(tx *change.Transaction) {
	o := &change.Oversized{Bytes: d.cutAway}
	var changes []change.Change
	// keptBefore[i] counts the changes kept before change i.
	keptBefore := make([]int, len(tx.Changes)+1)
	for i := range tx.Changes {
		c := &tx.Changes[i]
		keptBefore[i+1] = keptBefore[i]
		if slices.Contains(d.limits.KeptTables, c.Table) {
			changes = append(changes, *c)
			keptBefore[i+1]++
			continue
		}
		note(o, c, c.Size())
	}
	var messages []change.Message
	for _, m := range tx.Messages {
		if !slices.Contains(d.limits.KeptPrefixes, m.Prefix) {
			o.Bytes += m.Size()
			continue
		}
		m.Position = keptBefore[m.Position]
		messages = append(messages, m)
	}
	tx.Changes, tx.Messages, tx.Oversized = changes, messages, o
	tx.Size = 0
	for i := range changes {
		tx.Size += changes[i].Size()
	}
	for i := range messages {
		tx.Size += messages[i].Size()
	}
}

// cut keeps of c only its keys: Key, the old row where it is only the key,
// and the key columns of the new row, so an update of the key still states
// both.
func cut(c *change.Change) {
	c.TooLarge = true
	if c.OldRowKind != change.OldKeyOnly {
		c.OldRowKind, c.OldRow = change.NoOldRow, nil
	}
	var newKey change.Row
	for _, col := range c.Columns {
		if v, ok := c.NewRow[col.Name]; ok && col.Key {
			if newKey == nil {
				newKey = change.Row{}
			}
			newKey[col.Name] = v
		}
	}
	c.NewRow = newKey
}

// cutTables lists the tables of tx's changes cut to their keys and of its
// marker, once each.
func cutTables(tx *change.Transaction) []change.Table {
	var out []change.Table
	add := func(t change.Table) {
		if !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	for i := range tx.Changes {
		if tx.Changes[i].TooLarge {
			add(tx.Changes[i].Table)
		}
	}
	if tx.Oversized != nil {
		for _, t := range tx.Oversized.Tables {
			add(t.Table)
		}
	}
	return out
}

// note counts c, of size, in the marker o.
func note(o *change.Oversized, c *change.Change, size int64) {
	o.Changes++
	o.Bytes += size
	if !slices.ContainsFunc(o.Tables, func(t change.TableColumns) bool { return t.Table == c.Table }) {
		o.Tables = append(o.Tables, change.TableColumns{Table: c.Table, Columns: c.Columns})
	}
}
