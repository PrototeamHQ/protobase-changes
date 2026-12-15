package serve

import (
	"errors"
	"net/http"

	"github.com/PrototeamHQ/protobase-changes/internal/cursor"
	"github.com/PrototeamHQ/protobase-changes/internal/destination"
	"github.com/PrototeamHQ/protobase-changes/internal/feed"
	"github.com/PrototeamHQ/protobase-changes/internal/stream"
	"github.com/PrototeamHQ/protobase-changes/internal/token"
)

var (
	// errUnknownApp means the path names no app this service follows.
	errUnknownApp = errors.New("unknown app")
	// errTooManyConnections means the app has as many consumers as its quota allows.
	errTooManyConnections = errors.New("too many connections")
)

// fail answers a request that cannot stream with the status its error
// stands for and a fixed message, never the error's own text.
func fail(w http.ResponseWriter, err error) {
	code, message := status(err)
	if code == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	http.Error(w, message, code)
}

func status(err error) (int, string) {
	switch {
	case errors.Is(err, errUnknownApp):
		return http.StatusNotFound, "unknown app"
	case errors.Is(err, errRemoved):
		return http.StatusNotFound, "unknown app"
	case errors.Is(err, errRestarted):
		return http.StatusServiceUnavailable, "the app's stream restarted"
	case errors.Is(err, errTooManyConnections):
		return http.StatusTooManyRequests, "the app has as many open connections as its quota allows"
	case errors.Is(err, token.ErrInvalid):
		return http.StatusUnauthorized, "invalid token"
	case errors.Is(err, stream.ErrExpired):
		return http.StatusUnauthorized, "the token expired"
	case errors.Is(err, stream.ErrRevoked):
		return http.StatusUnauthorized, "the session was revoked"
	case errors.Is(err, token.ErrConditions):
		return http.StatusBadRequest, "invalid conditions"
	case errors.Is(err, cursor.ErrInvalid):
		return http.StatusBadRequest, "invalid cursor"
	case errors.Is(err, stream.ErrGone):
		return http.StatusGone, "the changes after this cursor are no longer held; resync from a snapshot"
	case errors.Is(err, errNoStore):
		return http.StatusNotFound, "the app keeps no destinations"
	case errors.Is(err, destination.ErrInvalidToken):
		return http.StatusUnauthorized, "invalid token"
	case errors.Is(err, destination.ErrDefinitions):
		return http.StatusBadRequest, "invalid destinations"
	case errors.Is(err, destination.ErrStale):
		return http.StatusConflict, "a set issued later is kept"
	case errors.Is(err, destination.ErrUnknown):
		return http.StatusNotFound, "unknown destination"
	case errors.Is(err, destination.ErrSleeping):
		return http.StatusServiceUnavailable, "the app's database sleeps; try again once it wakes"
	case errors.Is(err, destination.ErrNotLoaded):
		return http.StatusServiceUnavailable, "the app's destinations are not loaded yet"
	case errors.Is(err, destination.ErrReadOnly):
		return http.StatusServiceUnavailable, "the app's database refuses writes for now; try again"
	case errors.Is(err, errBody):
		return http.StatusBadRequest, "the body could not be read"
	case errors.Is(err, errTooLarge):
		return http.StatusRequestEntityTooLarge, "the token is too large"
	case errors.Is(err, feed.ErrNotReady):
		return http.StatusServiceUnavailable, "the change stream has not caught up"
	}
	return http.StatusInternalServerError, "internal error"
}
