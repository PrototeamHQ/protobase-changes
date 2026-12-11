package destination

import (
	"errors"
	"testing"
)

// relayDestination is a valid relay destination publishing to url.
func relayDestination(url string) map[string]any {
	return map[string]any{
		"name": "broadcasts",
		"relay": map[string]any{"url": url, "key": "the relay key",
			"prefixes": map[string]any{"public": "public:", "private": "private:"}},
		"retry": map[string]any{"at_limit": "dead_letter"},
	}
}

func TestOpenSetReadsARelayDestination(t *testing.T) {
	set, err := OpenSet(setToken(t, now.Unix(), relayDestination("https://relay.example/apps/shop/publish")), ring, issuer)
	if err != nil {
		t.Fatal(err)
	}
	d := set.Destinations[0]
	want := Relay{URL: "https://relay.example/apps/shop/publish", Key: "the relay key", Public: "public:", Private: "private:"}
	if d.Relay == nil || *d.Relay != want || d.BatchSize != defaultBatchSize || d.Tries != maxTries || d.AtLimit != DeadLetter {
		t.Fatalf("relay destination %+v %+v", d, d.Relay)
	}
}

func TestOpenSetRefusesARelayDestination(t *testing.T) {
	with := func(key string, value any) map[string]any {
		d := relayDestination("https://relay.example/apps/shop/publish")
		d[key] = value
		return d
	}
	relay := func(url, key, public, private string) map[string]any {
		return with("relay", map[string]any{"url": url, "key": key, "prefixes": map[string]any{"public": public, "private": private}})
	}
	invalid := map[string]map[string]any{
		"url":            with("url", "https://receiver.example/hook"),
		"function":       with("function", "route"),
		"secret":         with("secret", secret),
		"payload":        with("payload", "raw"),
		"subs":           with("subs", []map[string]any{{"resource": "orders"}}),
		"events":         with("events", []map[string]any{{"type": "orders.paid", "resource": "orders"}}),
		"name":           with("name", "1st"),
		"batch size":     with("batch_size", maxBatchSize+1),
		"at limit":       with("retry", map[string]any{"at_limit": "drop"}),
		"relative url":   relay("/apps/shop/publish", "k", "public:", "private:"),
		"no key":         relay("https://relay.example/apps/shop/publish", "", "public:", "private:"),
		"same prefixes":  relay("https://relay.example/apps/shop/publish", "k", "room:", "room:"),
		"nested prefix":  relay("https://relay.example/apps/shop/publish", "k", "room:", "room:private:"),
		"no public":      relay("https://relay.example/apps/shop/publish", "k", "", "private:"),
		"unknown field":  with("relay", map[string]any{"url": "https://relay.example/apps/shop/publish", "key": "k", "app": "shop"}),
		"relay is empty": with("relay", map[string]any{}),
	}
	for name, d := range invalid {
		if _, err := OpenSet(setToken(t, now.Unix(), d), ring, issuer); !errors.Is(err, ErrDefinitions) {
			t.Errorf("%s: %v, want invalid destinations", name, err)
		}
	}
}
