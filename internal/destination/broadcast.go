package destination

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"strconv"

	"github.com/PrototeamHQ/protobase-changes/internal/feed"
)

// broadcastPrefix is the prefix of the transactional logical message that
// carries one broadcast, such as realtime.send() emits.
const broadcastPrefix = "protobase_broadcast"

// broadcast is the content of a protobase_broadcast message.
type broadcast struct {
	Topic   string          `json:"topic"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
	Private *bool           `json:"private"`
}

// publication is one broadcast, as the relay's publish command takes it.
type publication struct {
	ID      string          `json:"id"`
	Channel string          `json:"channel"`
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload"`
}

// publications makes a publication of each broadcast message of entry's
// transaction, in the order they were sent, on the channel of its topic:
// the private one when it is private, the public one otherwise. A message
// that is not a JSON object with a topic, an event, a payload and private
// is no broadcast and is skipped.
func (r *Relay) publications(entry *feed.Entry) []publication {
	var out []publication
	for i, m := range entry.Tx.Messages {
		if m.Prefix != broadcastPrefix {
			continue
		}
		var b broadcast
		if json.Unmarshal(m.Content, &b) != nil || b.Topic == "" || b.Event == "" || b.Private == nil ||
			len(b.Payload) == 0 || string(b.Payload) == "null" {
			continue
		}
		channel := r.Public + b.Topic
		if *b.Private {
			channel = r.Private + b.Topic
		}
		out = append(out, publication{ID: publicationID(entry.ID, i, channel), Channel: channel, Event: b.Event, Payload: b.Payload})
	}
	return out
}

// publicationID derives a publication's id from its transaction's, the
// message's place in it and its channel, so every replay of the transaction
// repeats it and the relay sends a repeat nowhere, while another destination
// that publishes the message to another channel of the same relay app does
// not pass for a repeat.
func publicationID(txID string, i int, channel string) string {
	sum := sha256.Sum256([]byte(txID + "\x00" + strconv.Itoa(i) + "\x00" + channel))
	return base64.RawURLEncoding.EncodeToString(sum[:16])
}
