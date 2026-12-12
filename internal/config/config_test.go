package config

import (
	"strings"
	"testing"
	"time"
)

const valid = `{"apps": [{"name": "shop", "database_url": "postgres://localhost/shop",
  "slot": "protobase_changes", "publication": "protobase_changes", "tail_transactions": 1000,
  "issuer": "https://shop.example", "key_files": ["/run/secrets/shop_key"]}], "listen": ":8080"}`

func TestParseValid(t *testing.T) {
	c, err := Parse(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Apps) != 1 || c.Apps[0].Slot != "protobase_changes" || c.Apps[0].TailTransactions != 1000 {
		t.Fatalf("parsed %+v", c)
	}
}

func TestParseAcceptsTrailingWhitespace(t *testing.T) {
	if _, err := Parse(strings.NewReader(valid + "\n \n")); err != nil {
		t.Fatal(err)
	}
}

// withApp adds fields to the valid config's app.
func withApp(fields string) string {
	return strings.Replace(valid, `["/run/secrets/shop_key"]`, `["/run/secrets/shop_key"], `+fields, 1)
}

func TestParseStore(t *testing.T) {
	for _, fields := range []string{
		`"store": {"kind": "postgres", "url": "postgres://localhost/shop"}`,
		`"store": {"kind": "sqlite", "path": "/var/lib/protobase-changes/shop.db"}, "functions_url": "http://shop.internal/api/functions"`,
	} {
		if _, err := Parse(strings.NewReader(withApp(fields))); err != nil {
			t.Errorf("%s: %v", fields, err)
		}
	}
}

func TestParseQuotas(t *testing.T) {
	c, err := Parse(strings.NewReader(withApp(`"quotas": {"changes_per_second": 5000, "connections": 200}`)))
	if err != nil {
		t.Fatal(err)
	}
	q := c.Apps[0].Quotas
	if *q.ChangesPerSecond != 5000 || *q.Connections != 200 {
		t.Fatalf("quotas %+v", q)
	}
	c, err = Parse(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	if q := c.Apps[0].Quotas; q.ChangesPerSecond != nil || q.Connections != nil {
		t.Fatalf("quotas left out are %+v, want unlimited", q)
	}
}

func TestParseSizes(t *testing.T) {
	c, err := Parse(strings.NewReader(withApp(`"max_row_bytes": 100000, "max_transaction_bytes": 200000, "tail_bytes": 300000`)))
	if err != nil {
		t.Fatal(err)
	}
	if a := c.Apps[0]; a.RowLimit() != 100000 || a.TransactionLimit() != 200000 || a.TailLimit() != 300000 {
		t.Fatalf("sizes %d %d %d", a.RowLimit(), a.TransactionLimit(), a.TailLimit())
	}
	c, err = Parse(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	if a := c.Apps[0]; a.RowLimit() != DefaultMaxRowBytes || a.TransactionLimit() != DefaultMaxTransactionBytes || a.TailLimit() != DefaultTailBytes {
		t.Fatalf("sizes left out are %d %d %d, want the defaults", a.RowLimit(), a.TransactionLimit(), a.TailLimit())
	}
}

func TestParseLive(t *testing.T) {
	c, err := Parse(strings.NewReader(withApp(`"live": {"transaction_rows": 50, "transaction_tests": 2000, "lag_seconds": 4, "queries": 3, "query_terms": 40, "terms": 90}`)))
	if err != nil {
		t.Fatal(err)
	}
	if l := c.Apps[0].Live; l.Rows() != 50 || l.Tests() != 2000 || l.Lag() != 4*time.Second || l.MaxQueries() != 3 || l.MaxQueryTerms() != 40 || l.MaxTerms() != 90 {
		t.Fatalf("live %+v", l)
	}
	c, err = Parse(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	if l := c.Apps[0].Live; l.Rows() != DefaultTransactionRows || l.Tests() != DefaultTransactionTests ||
		l.Lag() != DefaultLagSeconds*time.Second || l.MaxQueries() != DefaultQueries || l.MaxQueryTerms() != DefaultQueryTerms || l.MaxTerms() != DefaultTerms {
		t.Fatalf("live bounds left out are %+v, want the defaults", l)
	}
}

func TestParseRefuses(t *testing.T) {
	cases := map[string]string{
		"unknown field":              `{"apps": [], "extra": 1}`,
		"no apps":                    `{"listen": ":8080", "apps": []}`,
		"slot case":                  strings.Replace(valid, `"slot": "protobase_changes"`, `"slot": "Protobase"`, 1),
		"slot length":                strings.Replace(valid, `"slot": "protobase_changes"`, `"slot": "`+strings.Repeat("a", 64)+`"`, 1),
		"publication":                strings.Replace(valid, `"publication": "protobase_changes"`, `"publication": "a-b"`, 1),
		"no url":                     strings.Replace(valid, `"postgres://localhost/shop"`, `""`, 1),
		"no tail":                    strings.Replace(valid, `1000`, `0`, 1),
		"twice":                      strings.Replace(valid, `}]`, `}, `+valid[10:strings.Index(valid, `}]`)+1]+`]`, 1),
		"no listen":                  strings.Replace(valid, `":8080"`, `""`, 1),
		"no issuer":                  strings.Replace(valid, `"https://shop.example"`, `""`, 1),
		"no keys":                    strings.Replace(valid, `["/run/secrets/shop_key"]`, `[]`, 1),
		"trailing":                   valid + `{}`,
		"trailing ]":                 valid + `]`,
		"trailing }":                 valid + `}`,
		"slot digit":                 strings.Replace(valid, `"slot": "protobase_changes"`, `"slot": "123"`, 1),
		"store kind":                 withApp(`"store": {"kind": "mysql", "url": "x"}`),
		"live rows":                  withApp(`"live": {"transaction_rows": 0}`),
		"live tests":                 withApp(`"live": {"transaction_tests": -1}`),
		"row bytes too small":        withApp(`"max_row_bytes": 1000`),
		"tail bytes too small":       withApp(`"tail_bytes": 0`),
		"row past transaction":       withApp(`"max_row_bytes": 20000000`),
		"live unknown":               withApp(`"live": {"rows": 5}`),
		"live lag":                   withApp(`"live": {"lag_seconds": 0}`),
		"live lag past a day":        withApp(`"live": {"lag_seconds": 9223372037}`),
		"live queries":               withApp(`"live": {"queries": 0}`),
		"live query terms":           withApp(`"live": {"query_terms": 0}`),
		"live terms below one query": withApp(`"live": {"terms": 999}`),
		"store url":                  withApp(`"store": {"kind": "postgres", "path": "/tmp/x"}`),
		"store both":                 withApp(`"store": {"kind": "sqlite", "path": "/tmp/x", "url": "postgres://x"}`),
		"functions url":              withApp(`"functions_url": "shop.internal/api/functions"`),
		"no rate":                    withApp(`"quotas": {"changes_per_second": 0}`),
		"no connection":              withApp(`"quotas": {"connections": -1}`),
		"quota field":                withApp(`"quotas": {"bytes": 1}`),
	}
	for name, input := range cases {
		if _, err := Parse(strings.NewReader(input)); err == nil {
			t.Errorf("%s: parsed without error", name)
		}
	}
}
