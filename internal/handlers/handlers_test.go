package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testserver"
)

func job(payload string) store.Job {
	return store.Job{ID: "0190a000-0000-7000-8000-000000000001", FencingToken: 1, Payload: []byte(payload)}
}

func TestChecksum(t *testing.T) {
	ctx := context.Background()
	empty := sha256.Sum256(nil)
	if err := Checksum(ctx, job(fmt.Sprintf(`{"size_bytes":0,"expect_sha256":%q}`, hex.EncodeToString(empty[:])))); err != nil {
		t.Errorf("known checksum: %v", err)
	}
	a, _ := checksum(ctx, 7, 200_000)
	b, _ := checksum(ctx, 7, 200_000)
	c, _ := checksum(ctx, 8, 200_000)
	if a != b || a == c {
		t.Error("the checksum must depend only on seed and size")
	}
	for _, bad := range []string{
		`{"size_bytes":1,"expect_sha256":"00"}`, `{"size_bytes":-1}`, `{"size_bytes":99999999999}`,
		`{"sise_bytes":1}`, `not json`, `{} {}`, ``,
	} {
		if err := Checksum(ctx, job(bad)); !IsPermanent(err) {
			t.Errorf("payload %q: got %v, want a permanent error", bad, err)
		}
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if err := Checksum(stopped, job(`{"size_bytes":1073741824}`)); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v, want it to stop when cancelled", err)
	}
}

func TestFlaky(t *testing.T) {
	ctx := context.Background()
	run := func(seed int) string {
		var out strings.Builder
		for token := range int64(1000) {
			j := job(fmt.Sprintf(`{"seed":%d,"fail_rate":0.3}`, seed))
			j.FencingToken = token
			if Flaky(ctx, j) != nil {
				out.WriteByte('x')
			} else {
				out.WriteByte('.')
			}
		}
		return out.String()
	}
	first := run(1)
	if first != run(1) || first == run(2) {
		t.Error("the same seed must give the same failures, and another seed others")
	}
	if n := strings.Count(first, "x"); n < 230 || n > 370 {
		t.Errorf("%d of 1000 attempts failed, want about 300", n)
	}
	if err := Flaky(ctx, job(`{"fail_rate":0}`)); err != nil {
		t.Errorf("rate 0 failed: %v", err)
	}
	if err := Flaky(ctx, job(`{"fail_rate":1}`)); err == nil || IsPermanent(err) {
		t.Errorf("rate 1: got %v, want a temporary error", err)
	}
	if err := Flaky(ctx, job(`{"fail_rate":1,"permanent":true}`)); !IsPermanent(err) {
		t.Errorf("got %v, want a permanent error", err)
	}
	if err := Flaky(ctx, job(`{"fail_rate":2}`)); !IsPermanent(err) {
		t.Errorf("invalid rate: got %v", err)
	}
}

func callback(t *testing.T, base, path string) store.Job {
	t.Helper()
	p, err := json.Marshal(callbackPayload{URL: base + path, Body: "{}"})
	if err != nil {
		t.Fatal(err)
	}
	return job(string(p))
}

func host(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u.Host
}

func TestHTTPCallbackRepeatedKeyHasOneEffect(t *testing.T) {
	srv := httptest.NewServer(testserver.New())
	defer srv.Close()
	call := HTTPCallback([]string{host(t, srv.URL)})
	j := callback(t, srv.URL, "/callback?fail_first=1")
	if err := call(context.Background(), j); err == nil || IsPermanent(err) {
		t.Fatalf("503: got %v, want a temporary error", err)
	}
	for range 3 {
		if err := call(context.Background(), j); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := http.Get(srv.URL + "/accepted") //nolint:noctx // test
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var got testserver.Accepted
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if want := (testserver.Accepted{j.ID: 3}); !maps.Equal(got, want) {
		t.Errorf("accepted = %v, want %v", got, want)
	}
}

func TestHTTPCallbackStatusAndRedirect(t *testing.T) {
	reached := false
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var code int
		_, _ = fmt.Sscanf(r.URL.Path, "/%d", &code)
		w.Header().Set("Location", target.URL)
		w.WriteHeader(code)
	}))
	defer srv.Close()
	call := HTTPCallback([]string{host(t, srv.URL)})
	for code, permanent := range map[int]bool{302: true, 307: true, 400: true, 404: true, 408: false, 429: false, 500: false, 503: false} {
		err := call(context.Background(), callback(t, srv.URL, fmt.Sprintf("/%d", code)))
		if err == nil || IsPermanent(err) != permanent {
			t.Errorf("%d: got %v (permanent=%t), want permanent=%t", code, err, IsPermanent(err), permanent)
		}
	}
	if reached {
		t.Error("a redirect was followed off the allowlist")
	}
}

func TestHTTPCallbackAllowlist(t *testing.T) {
	reached := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer srv.Close()
	h := host(t, srv.URL)
	call := HTTPCallback([]string{"allowed.test:80"})
	for _, u := range []string{
		srv.URL, "http://allowed.test@" + h, "http://allowed.test:80@" + h, "http://allowed.test:81",
		"https://allowed.test", "file:///etc/passwd", "http://allowed.test.evil.test", "",
	} {
		if err := call(context.Background(), callback(t, u, "/")); !IsPermanent(err) {
			t.Errorf("%q: got %v, want a permanent refusal", u, err)
		}
	}
	if reached {
		t.Error("a host off the allowlist was called")
	}
}

func TestHTTPCallbackErrorHidesURL(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	h := host(t, srv.URL)
	srv.Close() // nothing listens now
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := HTTPCallback([]string{h})(ctx, callback(t, "http://"+h, "/?token=hunter2"))
	if err == nil || IsPermanent(err) || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("got %v, want a temporary error without the query string", err)
	}
}
