package relay

import (
	"fmt"
	"sync"

	"github.com/PrototeamHQ/protobase-changes/internal/config"
)

// Quota counts an app's live queries, and their terms, across every relay
// connection, within the app's live bounds. It is safe for concurrent use.
type Quota struct {
	live config.Live

	mu             sync.Mutex
	queries, terms int
}

func NewQuota(live config.Live) *Quota { return &Quota{live: live} }

// take counts one more live query of terms. reason says why it is refused,
// when it is, and how to make it fit.
func (q *Quota) take(terms int) (reason string) {
	if most := q.live.MaxQueryTerms(); terms > most {
		return fmt.Sprintf("the live query has %d terms, more than the %d live.query_terms allows: "+
			"subscribe to what its rows share, such as their parent's id, rather than an in of every row, and read only the fields the page shows", terms, most)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if most := q.live.MaxQueries(); q.queries >= most {
		return fmt.Sprintf("the app has %d live queries, as many as live.queries allows: "+
			"give a page one live query, with an in over the rows it shows, rather than one for each row", most)
	}
	if most := q.live.MaxTerms(); q.terms+terms > most {
		return fmt.Sprintf("the app's live queries have %d terms, and this one's %d would pass the %d live.terms allows: "+
			"make live queries smaller, with fewer values in an in and only the fields a page shows", q.terms, terms, most)
	}
	q.queries++
	q.terms += terms
	return ""
}

// release counts one live query of terms fewer.
func (q *Quota) release(terms int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.queries--
	q.terms -= terms
}
