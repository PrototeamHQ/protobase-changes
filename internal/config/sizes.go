package config

import "fmt"

// The defaults of the size bounds of an app.
const (
	DefaultMaxRowBytes         = 1 << 20
	DefaultMaxTransactionBytes = 16 << 20
	DefaultTailBytes           = 64 << 20
	// minSizeBound is the least a size bound may be: a change alone takes
	// half a kilobyte.
	minSizeBound = 64 << 10
)

// RowLimit is MaxRowBytes, or its default.
func (a App) RowLimit() int64 { return orDefault64(a.MaxRowBytes, DefaultMaxRowBytes) }

// TransactionLimit is MaxTransactionBytes, or its default.
func (a App) TransactionLimit() int64 {
	return orDefault64(a.MaxTransactionBytes, DefaultMaxTransactionBytes)
}

// TailLimit is TailBytes, or its default.
func (a App) TailLimit() int64 { return orDefault64(a.TailBytes, DefaultTailBytes) }

func orDefault64(v *int64, otherwise int64) int64 {
	if v == nil {
		return otherwise
	}
	return *v
}

func (a App) validateSizes() error {
	for name, v := range map[string]*int64{"max_row_bytes": a.MaxRowBytes, "max_transaction_bytes": a.MaxTransactionBytes, "tail_bytes": a.TailBytes} {
		if v != nil && *v < minSizeBound {
			return fmt.Errorf("%s must be at least %d", name, minSizeBound)
		}
	}
	if a.RowLimit() > a.TransactionLimit() {
		return fmt.Errorf("max_row_bytes must be at most max_transaction_bytes, %d", a.TransactionLimit())
	}
	return nil
}
