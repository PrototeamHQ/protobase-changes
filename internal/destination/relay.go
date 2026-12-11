package destination

import (
	"fmt"
	"net/url"
	"strings"
)

// Relay publishes the database's broadcasts, the protobase_broadcast
// messages of committed transactions, to the relay's channels: each reaches
// the sockets the app let join its channel, while the app itself may sleep.
type Relay struct {
	// URL is the relay's publish command for the app.
	URL string
	// Key is the app's API key at the relay.
	Key string
	// Public and Private start the channel of a public and of a private
	// message, before its topic.
	Public, Private string
}

type relayJSON struct {
	URL      string `json:"url"`
	Key      string `json:"key"`
	Prefixes struct {
		Public  string `json:"public"`
		Private string `json:"private"`
	} `json:"prefixes"`
}

// readRelay takes in's relay, which publishes instead of sending events, so
// the fields of the events are refused.
func (d *Definition) readRelay(in definitionJSON) error {
	if in.URL != "" || in.Function != "" || in.Secret != "" || in.Payload != "" || len(in.Subs) > 0 || len(in.Events) > 0 {
		return fmt.Errorf("relay destination %q takes no url, function, secret, payload, subs or events", d.Name)
	}
	r := in.Relay
	u, err := url.Parse(r.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("relay destination %q url must be an absolute http or https URL", d.Name)
	}
	if r.Key == "" {
		return fmt.Errorf("relay destination %q has no key", d.Name)
	}
	// Were one prefix the start of the other, a public topic's channel could
	// be a private topic's, and reach the sockets the app let join that one.
	public, private := r.Prefixes.Public, r.Prefixes.Private
	if strings.HasPrefix(public, private) || strings.HasPrefix(private, public) {
		return fmt.Errorf("relay destination %q prefixes must both be set, and neither may start the other", d.Name)
	}
	d.Relay = &Relay{URL: r.URL, Key: r.Key, Public: public, Private: private}
	return nil
}
