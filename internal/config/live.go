package config

import "fmt"

// Live bounds the work the relay's live queries of an app make the process
// do; a bound left out takes its default.
type Live struct {
	// TransactionRows bounds the rows of one transaction one live query is
	// sent: a live query that one transaction changes more of its rows of
	// ends with gap, and its page reads again instead.
	TransactionRows *int `json:"transaction_rows"`
	// TransactionTests bounds how many times one transaction's rows are
	// tested against the conditions of the app's live queries: past it,
	// every live query of a table the rest of the transaction changes ends
	// with gap.
	TransactionTests *int `json:"transaction_tests"`
}

// The defaults of Live's bounds.
const (
	DefaultTransactionRows  = 500
	DefaultTransactionTests = 1000000
)

// Rows is TransactionRows, or its default.
func (l Live) Rows() int { return orDefault(l.TransactionRows, DefaultTransactionRows) }

// Tests is TransactionTests, or its default.
func (l Live) Tests() int { return orDefault(l.TransactionTests, DefaultTransactionTests) }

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
	return nil
}
