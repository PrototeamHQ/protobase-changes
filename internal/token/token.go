// Package token opens the encrypted tokens an app issues for reading its changes.
package token

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/jackc/pglogrepl"

	"github.com/PrototeamHQ/protobase-changes/internal/keys"
	"github.com/PrototeamHQ/protobase-changes/internal/match"
)

// Payload is the shape of each change a token's consumer gets.
type Payload string

const (
	// Thin carries the resource, operation and key: enough to refetch through the app.
	Thin Payload = "thin"
	// Raw adds the rows as the WAL states them and the actor, for replicas.
	Raw Payload = "raw"
)

var (
	// ErrInvalid covers every token that does not open or validate, so a
	// caller learns nothing about which check failed.
	ErrInvalid = errors.New("invalid token")
	// ErrConditions means a subscription's conditions do not compile.
	ErrConditions = errors.New("invalid conditions")
)

// Token is what an opened token grants.
type Token struct {
	Subject string
	Session string
	Expiry  time.Time
	Payload Payload
	// Cursor is the position the app read its snapshot at, if it gave one.
	Cursor *pglogrepl.LSN
	// Subscriptions holds the token's subscriptions, each with its position
	// in the token as its id.
	Subscriptions *match.Index
}

type claims struct {
	Sid     string  `json:"sid"`
	Payload Payload `json:"payload"`
	Cursor  string  `json:"cursor"`
	Subs    []Sub   `json:"subs"`
}

// Sub is one subscription as a token lists it. Every and Key are for the
// relay's registrations: send its changes at most once per Every
// milliseconds, the latest change of each row, a row named by the values of
// its Key columns.
type Sub struct {
	Resource string          `json:"resource"`
	Where    json.RawMessage `json:"where"`
	Every    int             `json:"every,omitempty"`
	Key      []string        `json:"key,omitempty"`
}

// Subscriptions compiles subs into an index, each with its position as its
// id. A sub without a resource fails with ErrInvalid, and conditions that do
// not compile with ErrConditions.
func Subscriptions(subs []Sub) (*match.Index, error) {
	out, err := Compiled(subs)
	if err != nil {
		return nil, err
	}
	return match.NewIndex(out), nil
}

// Compiled compiles subs as Subscriptions does, without indexing them.
func Compiled(subs []Sub) ([]match.Subscription, error) {
	out := make([]match.Subscription, len(subs))
	for i, sub := range subs {
		if sub.Resource == "" {
			return nil, ErrInvalid
		}
		out[i] = match.Subscription{ID: i, Resource: sub.Resource}
		if len(sub.Where) == 0 || string(sub.Where) == "null" {
			continue
		}
		where, err := match.Compile(sub.Where)
		if err != nil {
			return nil, ErrConditions
		}
		out[i].Where = where
	}
	return out, nil
}

// Decrypt opens a compact JWE of alg dir and enc A256GCM under any key of the
// ring into each of out, as JSON claims. It reports whether a key opened it.
func Decrypt(raw string, ring keys.Ring, out ...any) bool {
	jwe, err := jwt.ParseEncrypted(raw, []jose.KeyAlgorithm{jose.DIRECT}, []jose.ContentEncryption{jose.A256GCM})
	if err != nil {
		return false
	}
	for _, key := range ring {
		if jwe.Claims(key, out...) == nil {
			return true
		}
	}
	return false
}

// Open decrypts a compact JWE of alg dir and enc A256GCM under any key of the
// ring, and checks it was issued by issuer, names a session and is valid at now.
func Open(raw string, ring keys.Ring, issuer string, now time.Time) (Token, error) {
	var std jwt.Claims
	var own claims
	opened := Decrypt(raw, ring, &std, &own)
	// RFC 7519 wants now before exp, which the library's check lets equal.
	if !opened || std.Expiry == nil || !now.Before(std.Expiry.Time()) ||
		std.ValidateWithLeeway(jwt.Expected{Issuer: issuer, Time: now}, 0) != nil {
		return Token{}, ErrInvalid
	}
	if own.Sid == "" || (own.Payload != Thin && own.Payload != Raw) || len(own.Subs) == 0 {
		return Token{}, ErrInvalid
	}

	t := Token{Subject: std.Subject, Session: own.Sid, Expiry: std.Expiry.Time(), Payload: own.Payload}
	subs, err := Subscriptions(own.Subs)
	if err != nil {
		return Token{}, err
	}
	t.Subscriptions = subs
	if own.Cursor != "" {
		lsn, err := pglogrepl.ParseLSN(own.Cursor)
		if err != nil {
			return Token{}, ErrInvalid
		}
		t.Cursor = &lsn
	}
	return t, nil
}
