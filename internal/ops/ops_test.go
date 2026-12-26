package ops

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url) //nolint:noctx // test
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body)
}

func TestHealthFollowsThePulse(t *testing.T) {
	t.Parallel()
	p := NewPulse(time.Hour)
	srv := httptest.NewServer(Handler(NewRegistry(), Checks{Live: p.Check}))
	defer srv.Close()
	if code, _ := get(t, srv.URL+"/healthz"); code != http.StatusOK {
		t.Errorf("beating: %d, want 200", code)
	}
	p.last.Store(time.Now().Add(-2 * time.Hour).UnixNano())
	if code, _ := get(t, srv.URL+"/healthz"); code != http.StatusServiceUnavailable {
		t.Errorf("stopped: %d, want 503", code)
	}
	p.Beat()
	if code, _ := get(t, srv.URL+"/healthz"); code != http.StatusOK {
		t.Errorf("beating again: %d, want 200", code)
	}
	if _, body := get(t, srv.URL+"/metrics"); !strings.Contains(body, "go_goroutines") {
		t.Error("no Go metrics")
	}
}

// During an outage of PostgreSQL, calls must go elsewhere but nothing restarts.
func TestReadyIsNotAlive(t *testing.T) {
	t.Parallel()
	down := func(context.Context) error { return errors.New("dial postgres.internal") }
	srv := httptest.NewServer(Handler(NewRegistry(), Checks{Live: Alive, Ready: down}))
	defer srv.Close()
	if code, _ := get(t, srv.URL+"/healthz"); code != http.StatusOK {
		t.Errorf("healthz: %d, want 200", code)
	}
	if code, body := get(t, srv.URL+"/readyz"); code != http.StatusServiceUnavailable || strings.Contains(body, "postgres") {
		t.Errorf("readyz: %d %q, want 503 without the reason", code, body)
	}
}
