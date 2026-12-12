package relay

import (
	"context"
	"encoding/json"

	"github.com/PrototeamHQ/protobase-changes/internal/feed"
)

// maxEventBytes bounds one event the service sends. The relay reads at most
// 32 MiB of one message and drops the connection past it, and with it the
// live queries of every app on it; half of that leaves room to spare.
const maxEventBytes = 16 << 20

// sendEntries sends items, entries of entry's transaction, in order, in as
// few events as keep each within the worker's maxEvent bytes. A
// registration whose entry alone would not fit ends with gap, and its page
// reads again.
func (w *worker) sendEntries(ctx context.Context, entry *feed.Entry, items []Entry) error {
	if len(items) == 0 {
		return nil
	}
	envelope := w.envelope(entry)
	// An event's entries are a list, so an empty one is its least.
	empty, err := json.Marshal(encodedEvent{Envelope: envelope, Data: encodedData{Registrations: []json.RawMessage{}}})
	if err != nil {
		return err
	}
	room := w.maxEvent - len(empty)
	var batch []json.RawMessage
	size := 0
	for _, item := range items {
		raw, err := json.Marshal(item)
		if err != nil {
			return err
		}
		if len(raw) > room {
			w.drop(item.ID)
			if err := w.notice(ctx, GapType, item.ID, ""); err != nil {
				return err
			}
			continue
		}
		// An entry after the first adds a comma.
		if len(batch) > 0 && size+1+len(raw) > room {
			if err := w.send(ctx, encodedEvent{Envelope: envelope, Data: encodedData{Registrations: batch}}); err != nil {
				return err
			}
			batch, size = nil, 0
		}
		if len(batch) > 0 {
			size++
		}
		batch = append(batch, raw)
		size += len(raw)
	}
	if len(batch) == 0 {
		return nil
	}
	return w.send(ctx, encodedEvent{Envelope: envelope, Data: encodedData{Registrations: batch}})
}
