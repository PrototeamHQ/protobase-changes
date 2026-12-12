package event

import (
	"encoding/json"
	"slices"

	"github.com/PrototeamHQ/protobase-changes/internal/change"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

// Cut reports whether tx lost rows of a resource a subscription of ix is to:
// a change cut to its key, or a table of the marker of a transaction past
// its bound. Its subscribers must read again, since the service cannot tell
// which of their rows it changed, nor how.
func Cut(tx *change.Transaction, ix *match.Index) bool {
	for _, t := range tx.Cut {
		if resource, ok := Resource(t); ok && ix.Has(resource) {
			return true
		}
	}
	return false
}

// withMarker is tx's changes, then, of an oversized transaction, one TooLarge
// change of each table of its marker that states only the table and its
// columns.
func withMarker(tx *change.Transaction) []change.Change {
	if tx.Oversized == nil {
		return tx.Changes
	}
	out := slices.Clone(tx.Changes)
	for _, t := range tx.Oversized.Tables {
		out = append(out, change.Change{Table: t.Table, Columns: t.Columns, TooLarge: true})
	}
	return out
}

// tooLarge is c, which the service did not hold whole, as a destination
// gets it: whatever its subscriptions, since their conditions cannot be
// tested, with its keys and TooLarge, for it to read the row by its key.
func tooLarge(resource string, c *change.Change, payload token.Payload, actor json.RawMessage) Change {
	out := Change{Resource: resource, Operation: c.Operation, Key: values(c.Key), TooLarge: true}
	if payload == token.Raw {
		out.OldRow, out.NewRow, out.Actor = values(c.OldRow), values(c.NewRow), actor
	}
	return out
}

// actorAt is the actor of change i, or none for a change of a marker.
func actorAt(actors []json.RawMessage, i int) json.RawMessage {
	if i < len(actors) {
		return actors[i]
	}
	return nil
}
