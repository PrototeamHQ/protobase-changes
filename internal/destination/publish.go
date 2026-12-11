package destination

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// maxRelayAnswer bounds what is read of the relay's answer, a small JSON object.
const maxRelayAnswer = 64 << 10

// publish sends each publication to the relay in order, under its id, so
// the relay sends none again that a failed try already published. The
// relay refuses a publication for what it holds with 400 or 413, such as
// a reserved event name, a payload that is not an object or one over its
// request limit; no try can change that, so it is skipped, as a broadcast
// that cannot be sent is dropped. Any other answer outside 2xx fails the try.
func (s *Sender) publish(ctx context.Context, r *Relay, pubs []publication) error {
	for _, p := range pubs {
		if err := s.publishOne(ctx, r, p); err != nil {
			return err
		}
	}
	return nil
}

func (s *Sender) publishOne(ctx context.Context, r *Relay, p publication) error {
	body, err := json.Marshal(p)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+r.Key)
	resp, err := s.do(ctx, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// Read to the end, so the connection serves the next publication.
	io.Copy(io.Discard, io.LimitReader(resp.Body, maxRelayAnswer))
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode <= 299,
		resp.StatusCode == http.StatusBadRequest, resp.StatusCode == http.StatusRequestEntityTooLarge:
		return nil
	}
	return &failure{
		reason:     fmt.Sprintf("the relay answered %d", resp.StatusCode),
		retryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), s.Now()),
	}
}
