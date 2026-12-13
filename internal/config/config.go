// Package config reads the apps protobase-changes follows.
package config

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"regexp"
)

// App is one app database to follow.
type App struct {
	Name        string `json:"name"`
	DatabaseURL string `json:"database_url"`
	// Slot is the logical replication slot, created on first start.
	Slot string `json:"slot"`
	// Publication must exist, publish every change of its tables and list
	// the revocations table, or be of all tables.
	Publication string `json:"publication"`
	// TailTransactions bounds how many committed transactions stay in memory.
	TailTransactions int `json:"tail_transactions"`
	// TailBytes bounds the memory the transactions in memory take, about.
	TailBytes *int64 `json:"tail_bytes"`
	// MaxRowBytes bounds the memory one change's rows take, about: a larger
	// change keeps only its key.
	MaxRowBytes *int64 `json:"max_row_bytes"`
	// MaxTransactionBytes bounds the memory one transaction takes, about: a
	// larger one keeps only a marker of its tables.
	MaxTransactionBytes *int64 `json:"max_transaction_bytes"`
	// Archive is optional: without it, nothing confirms the slot.
	Archive *Archive `json:"archive"`
	// Issuer is the iss every token of the app carries, and the source of its events.
	Issuer string `json:"issuer"`
	// KeyFiles hold the keys shared with the app: the first encrypts, every one decrypts.
	KeyFiles []string `json:"key_files"`
	// RelayKeyFiles hold the keys the relay's connection authenticates with
	// for this app, apart from KeyFiles: any one of them covers the app.
	RelayKeyFiles []string `json:"relay_key_files"`
	// Store keeps the app's destinations and their cursors; without one the
	// app has no destinations.
	Store *Store `json:"store"`
	// FunctionsURL is where the app's API functions are served, which
	// function destinations call by name.
	FunctionsURL string `json:"functions_url"`
	// Quotas bound what the app may take of a process that serves many apps.
	Quotas Quotas `json:"quotas"`
	// Live bounds the work of the relay's live queries of the app.
	Live Live `json:"live"`
	// Sleeping says the app's database sleeps: nothing connects to it until
	// a reload says it woke, and everything the app serves stays as it is.
	Sleeping bool `json:"sleeping"`
}

// Quotas bound one app's share of the process; a quota left out is unlimited.
type Quotas struct {
	// ChangesPerSecond bounds the row changes the app's stream takes in per
	// second, a second's worth at once. Postgres keeps the WAL meanwhile.
	ChangesPerSecond *int `json:"changes_per_second"`
	// Connections bounds the consumers pulling the app's changes at once.
	Connections *int `json:"connections"`
}

// StoreKind names the database a store keeps its state in.
type StoreKind string

const (
	Postgres StoreKind = "postgres"
	SQLite   StoreKind = "sqlite"
)

// Store is where destination definitions and state are kept: a Postgres
// database, in a changes schema, or a SQLite file.
type Store struct {
	Kind StoreKind `json:"kind"`
	// URL is the Postgres database, for kind postgres.
	URL string `json:"url"`
	// Path is the SQLite file, for kind sqlite.
	Path string `json:"path"`
}

type Config struct {
	// Listen is the address the pull endpoints serve on, such as ":8080".
	Listen string `json:"listen"`
	Apps   []App  `json:"apps"`
}

// identifier matches a slot or publication name that needs no quoting in a
// replication command: it must not start with a digit, which reads as a number.
var identifier = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// Parse reads a JSON config, refusing unknown fields and invalid apps.
func Parse(r io.Reader) (Config, error) {
	var c Config
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return c, fmt.Errorf("config: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return c, fmt.Errorf("config: unexpected data after the JSON object")
	}
	return c, c.validate()
}

func (c Config) validate() error {
	if c.Listen == "" {
		return fmt.Errorf("config: listen is empty")
	}
	if len(c.Apps) == 0 {
		return fmt.Errorf("config: apps lists no app")
	}
	names := map[string]bool{}
	for i, app := range c.Apps {
		if app.Name == "" {
			return fmt.Errorf("config: apps[%d] has no name", i)
		}
		if names[app.Name] {
			return fmt.Errorf("config: app %q is listed twice", app.Name)
		}
		names[app.Name] = true
		if app.DatabaseURL == "" {
			return fmt.Errorf("config: app %q has no database_url", app.Name)
		}
		if !identifier.MatchString(app.Slot) {
			return fmt.Errorf("config: app %q slot must be 1 to 63 lowercase letters, digits or underscores, not starting with a digit", app.Name)
		}
		if !identifier.MatchString(app.Publication) {
			return fmt.Errorf("config: app %q publication must be 1 to 63 lowercase letters, digits or underscores, not starting with a digit", app.Name)
		}
		if app.TailTransactions < 1 {
			return fmt.Errorf("config: app %q tail_transactions must be at least 1", app.Name)
		}
		if app.Issuer == "" {
			return fmt.Errorf("config: app %q has no issuer", app.Name)
		}
		if err := app.validateSizes(); err != nil {
			return fmt.Errorf("config: app %q %w", app.Name, err)
		}
		if len(app.KeyFiles) == 0 {
			return fmt.Errorf("config: app %q lists no key_files", app.Name)
		}
		if app.Archive != nil {
			if err := app.Archive.validate(app.Name); err != nil {
				return err
			}
		}
		if err := app.Store.validate(); err != nil {
			return fmt.Errorf("config: app %q %w", app.Name, err)
		}
		if app.FunctionsURL != "" && !absoluteHTTP(app.FunctionsURL) {
			return fmt.Errorf("config: app %q functions_url must be an absolute http or https URL", app.Name)
		}
		if q := app.Quotas.ChangesPerSecond; q != nil && *q < 1 {
			return fmt.Errorf("config: app %q quotas.changes_per_second must be at least 1", app.Name)
		}
		if q := app.Quotas.Connections; q != nil && *q < 1 {
			return fmt.Errorf("config: app %q quotas.connections must be at least 1", app.Name)
		}
		if err := app.Live.validate(); err != nil {
			return fmt.Errorf("config: app %q %w", app.Name, err)
		}
	}
	return nil
}

func (s *Store) validate() error {
	if s == nil {
		return nil
	}
	switch {
	case s.Kind == Postgres && s.URL != "" && s.Path == "":
		return nil
	case s.Kind == SQLite && s.Path != "" && s.URL == "":
		return nil
	}
	return fmt.Errorf("store must be {\"kind\": \"postgres\", \"url\": ...} or {\"kind\": \"sqlite\", \"path\": ...}")
}

func absoluteHTTP(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}
