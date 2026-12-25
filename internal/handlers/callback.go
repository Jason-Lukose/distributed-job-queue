package handlers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

type callbackPayload struct {
	URL  string `json:"url"`
	Body string `json:"body"`
}

// HTTPCallback returns a handler that POSTs to an allowlisted "host:port".
//
// The Idempotency-Key header is the job ID, so it is the same on every attempt.
// A worker can crash after the call but before recording it; the receiver must
// use the key to ignore the repeat.
func HTTPCallback(allowed []string) Func {
	client := &http.Client{
		// No proxy, and never follow redirects: either could send the request
		// to a host that is not on the allowlist.
		Transport: &http.Transport{
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return func(ctx context.Context, job store.Job) error {
		var p callbackPayload
		if err := decode(job.Payload, &p); err != nil {
			return err
		}
		u, err := url.Parse(p.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
			return Permanent(errors.New("url must be http or https, without credentials"))
		}
		if !slices.Contains(allowed, hostPort(u)) {
			return Permanent(fmt.Errorf("host %q is not on the allowlist", hostPort(u)))
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewBufferString(p.Body))
		if err != nil {
			return Permanent(errors.New("could not build the request"))
		}
		req.Header.Set("Idempotency-Key", job.ID)
		resp, err := client.Do(req)
		if err != nil {
			// url.Error repeats the URL, which may hold a secret in its query.
			var ue *url.Error
			if errors.As(err, &ue) {
				err = ue.Err
			}
			return fmt.Errorf("call %s: %w", u.Host, err)
		}
		defer func() { _ = resp.Body.Close() }()
		_, _ = io.CopyN(io.Discard, resp.Body, 64<<10) // lets the connection be reused
		return statusError(resp.StatusCode)
	}
}

func hostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = map[string]string{"http": "80", "https": "443"}[u.Scheme]
	}
	return u.Hostname() + ":" + port
}

func statusError(code int) error {
	switch {
	case code >= 200 && code < 300:
		return nil
	case code >= 500, code == http.StatusRequestTimeout, code == http.StatusTooEarly, code == http.StatusTooManyRequests:
		return fmt.Errorf("server returned %d", code)
	default:
		return Permanent(fmt.Errorf("server returned %d", code))
	}
}
