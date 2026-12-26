package web

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
)

const (
	goodKey = "test-key-123"
	script  = "<script>alert(1)</script>"
)

// fake is a JobQueueService that accepts one key and records what it was asked.
type fake struct {
	pb.UnimplementedJobQueueServiceServer
	mu      sync.Mutex
	err     error // returned by every call once the key has passed
	expired bool
	list    *pb.ListJobsRequest
	retried []string
}

func (f *fake) check(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get("authorization"); f.expired || len(got) != 1 || got[0] != "Bearer "+goodKey {
		return status.Error(codes.Unauthenticated, "invalid API key")
	}
	return f.err
}

func deadJob() *pb.Job {
	return &pb.Job{
		Id: "job-1", TenantId: "acme", Type: "flaky", Payload: []byte("secret-payload"),
		Status: pb.JobStatus_JOB_STATUS_DEAD, AttemptCount: 2, MaxAttempts: 2,
		CreatedAt: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)), LastError: script,
	}
}

func (f *fake) ListJobs(ctx context.Context, r *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	f.list = r
	if r.GetStatus() == pb.JobStatus_JOB_STATUS_RUNNING {
		return &pb.ListJobsResponse{}, nil
	}
	return &pb.ListJobsResponse{Jobs: []*pb.Job{deadJob()}, NextPageToken: "next-token"}, nil
}

func (f *fake) GetJob(ctx context.Context, r *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	job := deadJob()
	job.Id = r.GetJobId()
	if job.Id == "job-ok" {
		job.Status = pb.JobStatus_JOB_STATUS_SUCCEEDED
	}
	start := time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC)
	return &pb.GetJobResponse{Job: job, Attempts: []*pb.JobAttempt{{
		FencingToken: 41, WorkerId: "worker-a", Outcome: "lease_expired", Error: script,
		StartedAt: timestamppb.New(start), FinishedAt: timestamppb.New(start.Add(1500 * time.Millisecond)),
	}}}, nil
}

func (f *fake) RetryJob(ctx context.Context, r *pb.RetryJobRequest) (*pb.RetryJobResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	if r.GetTenantId() != "" {
		return nil, status.Error(codes.InvalidArgument, "tenant_id should be empty")
	}
	f.retried = append(f.retried, r.GetJobId())
	return &pb.RetryJobResponse{}, nil
}

// setup serves f over an in-memory connection and returns the pages and their log.
func setup(t *testing.T) (*fake, http.Handler, *bytes.Buffer) {
	t.Helper()
	f := &fake{}
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	pb.RegisterJobQueueServiceServer(g, f)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	logs := &bytes.Buffer{}
	return f, New(pb.NewJobQueueServiceClient(conn), slog.New(slog.NewTextHandler(logs, nil))), logs
}

func session(key string) *http.Cookie {
	return &http.Cookie{Name: cookieName, Value: base64.RawURLEncoding.EncodeToString([]byte(key))}
}

type response struct {
	code    int
	header  http.Header
	cookies []*http.Cookie
	body    string
}

// do sends one request. A non-nil form makes it a POST; key "" means signed out.
func do(t *testing.T, h http.Handler, target, key string, form url.Values, headers ...string) response {
	t.Helper()
	method, body := http.MethodGet, io.Reader(nil)
	if form != nil {
		method, body = http.MethodPost, strings.NewReader(form.Encode())
	}
	r := httptest.NewRequestWithContext(t.Context(), method, target, body)
	if form != nil {
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	if key != "" {
		r.AddCookie(session(key))
	}
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	res := w.Result()
	defer func() { _ = res.Body.Close() }()
	return response{res.StatusCode, res.Header, res.Cookies(), w.Body.String()}
}

func want(t *testing.T, res response, code int, parts ...string) {
	t.Helper()
	body := res.body
	if res.code != code {
		t.Errorf("status = %d, want %d", res.code, code)
	}
	for _, p := range parts {
		if !strings.Contains(body, p) {
			t.Errorf("body lacks %q:\n%s", p, body)
		}
	}
	for _, secret := range []string{goodKey, "secret-payload", script} {
		if strings.Contains(body, secret) {
			t.Errorf("body contains %q", secret)
		}
	}
}

func TestSignIn(t *testing.T) {
	f, h, logs := setup(t)

	res := do(t, h, "/", "", nil)
	if res.code != http.StatusSeeOther || res.header.Get("Location") != "/login" {
		t.Errorf("signed out: %d to %q", res.code, res.header.Get("Location"))
	}
	for _, key := range []string{"wrong-key", "", "has space", "caf\u00e9", strings.Repeat("k", maxKeyBytes+1)} {
		res := do(t, h, "/login", "", url.Values{"key": {key}})
		want(t, res, http.StatusUnauthorized, "was not accepted")
		if len(res.cookies) != 0 {
			t.Errorf("key %q set a cookie", key)
		}
	}
	res = do(t, h, "/login", "", url.Values{"key": {strings.Repeat("k", 2*maxFormBytes)}})
	want(t, res, http.StatusBadRequest, "could not be read")

	res = do(t, h, "/login", "", url.Values{"key": {"  " + goodKey + "\n"}})
	if res.code != http.StatusSeeOther || len(res.cookies) != 1 {
		t.Fatalf("sign in: %d, cookies %v", res.code, res.cookies)
	}
	c := res.cookies[0]
	if c.Value != session(goodKey).Value || !c.HttpOnly || c.SameSite != http.SameSiteStrictMode ||
		c.Path != "/" || c.Secure || !c.Expires.IsZero() || c.MaxAge != 0 {
		t.Errorf("cookie = %+v", c)
	}
	res = do(t, h, "https://localhost/login", "", url.Values{"key": {goodKey}})
	if cs := res.cookies; len(cs) != 1 || !cs[0].Secure {
		t.Errorf("over TLS the cookie must be Secure: %v", cs)
	}

	res = do(t, h, "/logout", goodKey, url.Values{})
	if cs := res.cookies; len(cs) != 1 || cs[0].MaxAge >= 0 || res.header.Get("Location") != "/login?signedout=1" {
		t.Errorf("sign out: %v", res.header)
	}

	// A key in the address would end up in histories and logs.
	res = do(t, h, "/login?key="+goodKey, "", url.Values{})
	want(t, res, http.StatusUnauthorized, "was not accepted")

	f.expired = true
	for _, target := range []string{"/", "/jobs/job-1", "/jobs/job-1/replay"} {
		var form url.Values
		if strings.HasSuffix(target, "replay") {
			form = url.Values{}
		}
		res := do(t, h, target, goodKey, form)
		want(t, res, http.StatusUnauthorized, "no longer accepted", `name="key"`)
		if cs := res.cookies; len(cs) != 1 || cs[0].MaxAge >= 0 {
			t.Errorf("%s: cookie not cleared: %v", target, cs)
		}
	}
	if strings.Contains(logs.String(), goodKey) || strings.Contains(logs.String(), session(goodKey).Value) {
		t.Error("key in the log")
	}
}

func TestPages(t *testing.T) {
	f, h, _ := setup(t)

	res := do(t, h, "/", goodKey, nil)
	want(t, res, http.StatusOK, `href="/jobs/job-1"`, "2 / 2", "normal", "&lt;script&gt;",
		"2026-01-02 03:04:05 UTC", `href="/?page_token=next-token"`)
	for header, value := range map[string]string{
		"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer",
		"Content-Security-Policy": "default-src 'none'; style-src 'self'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
	} {
		if got := res.header.Get(header); got != value {
			t.Errorf("%s = %q", header, got)
		}
	}

	res = do(t, h, "/?status=dead&page_token=abc", goodKey, nil)
	want(t, res, http.StatusOK, `href="/?page_token=next-token&amp;status=dead"`, `href="/?status=dead">First page`,
		`href="/?status=dead" aria-current="page"`)
	if f.list.GetStatus() != pb.JobStatus_JOB_STATUS_DEAD || f.list.GetPageToken() != "abc" || f.list.GetTenantId() != "" {
		t.Errorf("request = %v", f.list)
	}
	res = do(t, h, "/?status=running", goodKey, nil)
	want(t, res, http.StatusOK, "No jobs to show")
	res = do(t, h, "/?status=nonsense", goodKey, nil)
	want(t, res, http.StatusBadRequest, "no such status")

	res = do(t, h, "/jobs/job-1", goodKey, nil)
	want(t, res, http.StatusOK, "41", "worker-a", "lease_expired", "1.5s", "14 bytes", "&lt;script&gt;",
		`action="/jobs/job-1/replay"`)
	res = do(t, h, "/jobs/job-ok", goodKey, nil)
	want(t, res, http.StatusOK, "succeeded")
	if strings.Contains(res.body, "/replay") {
		t.Error("replay offered for a job that is not dead")
	}

	for _, target := range []string{"/?page_token=%ff", "/jobs/%ff"} {
		want(t, do(t, h, target, goodKey, nil), http.StatusBadRequest, "not valid")
	}
	res = do(t, h, "/nowhere", goodKey, nil)
	want(t, res, http.StatusNotFound, "no page", `href="/"`)
	res = do(t, h, "/style.css", "", nil)
	if res.code != http.StatusOK || !strings.HasPrefix(res.header.Get("Content-Type"), "text/css") {
		t.Errorf("style.css: %d %q", res.code, res.header.Get("Content-Type"))
	}
}

func TestReplay(t *testing.T) {
	f, h, _ := setup(t)

	if do(t, h, "/jobs/job-1/replay", goodKey, nil); len(f.retried) != 0 {
		t.Error("a link was enough to replay a job")
	}
	res := do(t, h, "/jobs/job-1/replay", goodKey, url.Values{},
		"Sec-Fetch-Site", "cross-site", "Origin", "https://evil.example")
	want(t, res, http.StatusForbidden, "another site")
	res = do(t, h, "/jobs/job-1/replay", goodKey, url.Values{}, "Origin", "https://evil.example")
	want(t, res, http.StatusForbidden, "another site")
	if len(f.retried) != 0 {
		t.Fatalf("cross-origin request replayed %v", f.retried)
	}

	// Referrer-Policy no-referrer makes browsers send "Origin: null".
	res = do(t, h, "/jobs/job-1/replay", goodKey, url.Values{}, "Sec-Fetch-Site", "same-origin", "Origin", "null")
	if res.code != http.StatusSeeOther || res.header.Get("Location") != "/jobs/job-1?replayed=1" {
		t.Errorf("replay: %d to %q", res.code, res.header.Get("Location"))
	}
	if len(f.retried) != 1 || f.retried[0] != "job-1" {
		t.Errorf("retried = %v", f.retried)
	}
	res = do(t, h, "/jobs/job-1?replayed=1", goodKey, nil)
	want(t, res, http.StatusOK, "Replay accepted")

	f.err = status.Error(codes.FailedPrecondition, "job is not dead")
	res = do(t, h, "/jobs/job-1/replay", goodKey, url.Values{})
	want(t, res, http.StatusConflict, "job is not dead", `href="/jobs/job-1"`)
}

func TestErrors(t *testing.T) {
	f, h, logs := setup(t)
	for code, httpStatus := range map[codes.Code]int{
		codes.NotFound:          http.StatusNotFound,
		codes.InvalidArgument:   http.StatusBadRequest,
		codes.PermissionDenied:  http.StatusForbidden,
		codes.ResourceExhausted: http.StatusTooManyRequests,
		codes.Unavailable:       http.StatusServiceUnavailable,
		codes.DeadlineExceeded:  http.StatusServiceUnavailable,
		codes.Internal:          http.StatusInternalServerError,
	} {
		f.err = status.Error(code, "db-7 is down")
		res := do(t, h, "/jobs/job-1", goodKey, nil)
		want(t, res, httpStatus, `href="/"`, "Sign out")
		if httpStatus >= 500 && strings.Contains(res.body, "db-7") {
			t.Errorf("%s: the page shows internal details", code)
		}
	}
	f.err = status.Error(codes.Unavailable, "down")
	res := do(t, h, "/login", "", url.Values{"key": {goodKey}})
	want(t, res, http.StatusServiceUnavailable, "did not answer")
	if len(res.cookies) != 0 {
		t.Error("cookie set although the key was not checked")
	}
	if !strings.Contains(logs.String(), "api call failed") || strings.Contains(logs.String(), goodKey) || strings.Contains(logs.String(), session(goodKey).Value) {
		t.Errorf("log = %s", logs.String())
	}
}
