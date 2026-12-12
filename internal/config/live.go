package config

import (
	"fmt"
	"time"
)

// Live bounds the work the relay's live queries of an app make the process
// do; a bound left out takes its default.
type Live struct {
	// TransactionRows bounds the rows of one transaction one live query is
	// sent: a live query that one transaction changes more of its rows of
	// ends with gap, and its page reads again instead.
	TransactionRows *int `json:"transaction_rows"`
	// TransactionTests bounds the terms of the app's live queries' conditions
	// one transaction's rows are tested against, each test counting the
	// terms of the conditions it tests: past it, every live query of a table
	// the rest of the transaction changes ends with gap.
	TransactionTests *int `json:"transaction_tests"`
	// LagSeconds bounds how long a transaction the feed holds waits for a
	// live query that has not had it: a live query the service got to no
	// sooner ends with gap, and its page reads again.
	LagSeconds *int `json:"lag_seconds"`
	// Queries bounds the app's live queries at once, across every relay
	// connection: a register past it is refused.
	Queries *int `json:"queries"`
	// QueryTerms bounds the terms of one live query: each condition, each
	// value an in lists, each key column and each field counts one.
	QueryTerms *int `json:"query_terms"`
	// Terms bounds the terms of the app's live queries together, which the
	// memory they take follows.
	Terms *int `json:"terms"`
}

// The defaults of Live's bounds.
const (
	DefaultTransactionRows  = 500
	DefaultTransactionTests = 1000000
	DefaultLagSeconds       = 10
	DefaultQueries          = 10000
	DefaultQueryTerms       = 1000
	DefaultTerms            = 200000
)

// maxLagSeconds keeps a lag a day at most, well within a time.Duration.
const maxLagSeconds = 86400

// Rows is TransactionRows, or its default.
func (l Live) Rows() int { return orDefault(l.TransactionRows, DefaultTransactionRows) }

// Tests is TransactionTests, or its default.
func (l Live) Tests() int { return orDefault(l.TransactionTests, DefaultTransactionTests) }

// Lag is LagSeconds, or its default.
func (l Live) Lag() time.Duration {
	return time.Duration(orDefault(l.LagSeconds, DefaultLagSeconds)) * time.Second
}

// MaxQueries is Queries, or its default.
func (l Live) MaxQueries() int { return orDefault(l.Queries, DefaultQueries) }

// MaxQueryTerms is QueryTerms, or its default.
func (l Live) MaxQueryTerms() int { return orDefault(l.QueryTerms, DefaultQueryTerms) }

// MaxTerms is Terms, or its default.
func (l Live) MaxTerms() int { return orDefault(l.Terms, DefaultTerms) }

func orDefault(v *int, otherwise int) int {
	if v == nil {
		return otherwise
	}
	return *v
}

func (l Live) validate() error {
	if v := l.TransactionRows; v != nil && *v < 1 {
		return fmt.Errorf("live.transaction_rows must be at least 1")
	}
	if v := l.TransactionTests; v != nil && *v < 1 {
		return fmt.Errorf("live.transaction_tests must be at least 1")
	}
	if v := l.LagSeconds; v != nil && (*v < 1 || *v > maxLagSeconds) {
		return fmt.Errorf("live.lag_seconds must be 1 to %d, a day", maxLagSeconds)
	}
	if v := l.Queries; v != nil && *v < 1 {
		return fmt.Errorf("live.queries must be at least 1")
	}
	if v := l.QueryTerms; v != nil && *v < 1 {
		return fmt.Errorf("live.query_terms must be at least 1")
	}
	if l.MaxTerms() < l.MaxQueryTerms() {
		return fmt.Errorf("live.terms must be at least live.query_terms, %d", l.MaxQueryTerms())
	}
	return nil
}
