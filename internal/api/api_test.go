package api

import (
	"cmp"
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/devcerts"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

// fixture is a server as it runs in production, with TLS and login. The embedded
// client sends the key of whichever tenant a request names; raw sends none.
type fixture struct {
	pb.JobQueueServiceClient
	raw    pb.JobQueueServiceClient
	keys   map[string]string // by tenant
	health healthpb.HealthClient
	pool   *pgxpool.Pool
	store  *store.Store
	reg    *prometheus.Registry
	log    *logBuffer
	addr   string
	tls    *tls.Config // the client's
}

func setup(t *testing.T) fixture {
	t.Helper()
	pool := testdb.New(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	f := fixture{pool: pool, store: store.New(pool), keys: map[string]string{}, reg: prometheus.NewRegistry(), log: &logBuffer{}}
	for _, tenant := range []string{"acme", "globex"} {
		key, err := f.store.CreateKey(t.Context(), tenant, "")
		if err != nil {
			t.Fatal(err)
		}
		f.keys[tenant] = key
	}
	ca, err := devcerts.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	files, err := ca.Write(t.TempDir(), "api", -1, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	serverTLS, err := files.Server()
	if err != nil {
		t.Fatal(err)
	}
	if f.tls, err = files.Client(); err != nil {
		t.Fatal(err)
	}
	srv := New(f.store, []string{"checksum", "flaky"}, slog.New(slog.NewTextHandler(f.log, nil)), f.reg).Server(serverTLS)
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f.addr = lis.Addr().String()
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	dial := func(opts ...grpc.DialOption) *grpc.ClientConn {
		conn, err := grpc.NewClient(f.addr, append(opts, grpc.WithTransportCredentials(credentials.NewTLS(f.tls)))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	raw := dial()
	f.raw, f.health = pb.NewJobQueueServiceClient(raw), healthpb.NewHealthClient(raw)
	f.JobQueueServiceClient = pb.NewJobQueueServiceClient(dial(grpc.WithUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			key := f.keys[cmp.Or(req.(tenantRequest).GetTenantId(), "acme")]
			return next(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+key), method, req, reply, cc, opts...)
		})))
	return f
}

func request(edit func(*pb.SubmitJobRequest)) *pb.SubmitJobRequest {
	r := &pb.SubmitJobRequest{TenantId: "acme", Type: "checksum"}
	if edit != nil {
		edit(r)
	}
	return r
}

func wantCode(t *testing.T, name string, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Errorf("%s: got %s (%v), want %s", name, got, err, want)
	}
}

func TestSubmitValidation(t *testing.T) {
	t.Parallel()
	c := setup(t)
	type edit = func(*pb.SubmitJobRequest)
	for name, tc := range map[string]struct {
		edit edit
		want codes.Code
	}{
		"minimal":            {nil, codes.OK},
		"payload at limit":   {func(r *pb.SubmitJobRequest) { r.Payload = make([]byte, 262_144) }, codes.OK},
		"payload over limit": {func(r *pb.SubmitJobRequest) { r.Payload = make([]byte, 262_145) }, codes.InvalidArgument},
		"unknown type":       {func(r *pb.SubmitJobRequest) { r.Type = "shell" }, codes.InvalidArgument},
		"no tenant":          {func(r *pb.SubmitJobRequest) { r.TenantId = "" }, codes.OK},
		"NUL in key":         {func(r *pb.SubmitJobRequest) { r.IdempotencyKey = "a\x00" }, codes.InvalidArgument},
		"unknown priority":   {func(r *pb.SubmitJobRequest) { r.Priority = 9 }, codes.InvalidArgument},
		"too many attempts":  {func(r *pb.SubmitJobRequest) { r.MaxAttempts = 26 }, codes.InvalidArgument},
		"negative attempts":  {func(r *pb.SubmitJobRequest) { r.MaxAttempts = -1 }, codes.InvalidArgument},
		"zero timeout":       {func(r *pb.SubmitJobRequest) { r.Timeout = durationpb.New(0) }, codes.InvalidArgument},
		"long timeout":       {func(r *pb.SubmitJobRequest) { r.Timeout = durationpb.New(2 * time.Hour) }, codes.InvalidArgument},
		"far future":         {func(r *pb.SubmitJobRequest) { r.RunAt = timestamppb.New(time.Now().AddDate(2, 0, 0)) }, codes.InvalidArgument},
		"invalid time":       {func(r *pb.SubmitJobRequest) { r.RunAt = &timestamppb.Timestamp{Nanos: -1} }, codes.InvalidArgument},
	} {
		_, err := c.SubmitJob(context.Background(), request(tc.edit))
		wantCode(t, name, err, tc.want)
	}
}

func TestIdempotencyOverTheWire(t *testing.T) {
	t.Parallel()
	c := setup(t)
	ctx := context.Background()
	keyed := request(func(r *pb.SubmitJobRequest) { r.IdempotencyKey = "k" })
	first, err := c.SubmitJob(ctx, keyed)
	if err != nil {
		t.Fatal(err)
	}
	again, err := c.SubmitJob(ctx, keyed)
	if err != nil {
		t.Fatal(err)
	}
	if again.Job.Id != first.Job.Id || first.Deduplicated || !again.Deduplicated {
		t.Errorf("first=%v again=%v", first, again)
	}
	keyed.Payload = []byte("other")
	_, err = c.SubmitJob(ctx, keyed)
	wantCode(t, "reused key", err, codes.AlreadyExists)
}

func TestJobLifecycle(t *testing.T) {
	t.Parallel()
	c := setup(t)
	ctx := context.Background()
	later := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	resp, err := c.SubmitJob(ctx, request(func(r *pb.SubmitJobRequest) { r.RunAt = timestamppb.New(later); r.MaxAttempts = 1 }))
	if err != nil {
		t.Fatal(err)
	}
	id := resp.Job.Id
	if !resp.Job.RunAt.AsTime().Equal(later) || resp.Job.Status != pb.JobStatus_JOB_STATUS_QUEUED {
		t.Errorf("delayed job = %v", resp.Job)
	}

	_, err = c.GetJob(ctx, &pb.GetJobRequest{TenantId: "globex", JobId: id})
	wantCode(t, "another tenant's job", err, codes.NotFound)
	_, err = c.GetJob(ctx, &pb.GetJobRequest{TenantId: "acme", JobId: "nope"})
	wantCode(t, "malformed ID", err, codes.InvalidArgument)
	_, err = c.RetryJob(ctx, &pb.RetryJobRequest{TenantId: "acme", JobId: id})
	wantCode(t, "retry a queued job", err, codes.FailedPrecondition)

	if _, err := c.pool.Exec(ctx, `UPDATE jobs SET run_at = now()`); err != nil {
		t.Fatal(err)
	}
	jobs, err := c.store.Claim(ctx, "w", time.Minute, []string{id})
	if err != nil || len(jobs) != 1 {
		t.Fatalf("claimed %d, err=%v", len(jobs), err)
	}
	if _, err := c.store.Fail(ctx, id, jobs[0].FencingToken, "boom", false, 0); err != nil {
		t.Fatal(err)
	}
	got, err := c.GetJob(ctx, &pb.GetJobRequest{TenantId: "acme", JobId: id})
	if err != nil {
		t.Fatal(err)
	}
	if got.Job.Status != pb.JobStatus_JOB_STATUS_DEAD || len(got.Attempts) != 1 || got.Attempts[0].Error != "boom" {
		t.Errorf("dead job = %v", got)
	}
	if r, err := c.RetryJob(ctx, &pb.RetryJobRequest{TenantId: "acme", JobId: id}); err != nil || r.Job.AttemptCount != 0 {
		t.Errorf("retry = %v, err=%v", r, err)
	}
	if r, err := c.CancelJob(ctx, &pb.CancelJobRequest{TenantId: "acme", JobId: id}); err != nil || r.Job.Status != pb.JobStatus_JOB_STATUS_CANCELLED {
		t.Errorf("cancel = %v, err=%v", r, err)
	}
}

func TestListPaging(t *testing.T) {
	t.Parallel()
	c := setup(t)
	ctx := context.Background()
	for range 5 {
		if _, err := c.SubmitJob(ctx, request(nil)); err != nil {
			t.Fatal(err)
		}
	}
	seen, token, pages := map[string]bool{}, "", 0
	for {
		r, err := c.ListJobs(ctx, &pb.ListJobsRequest{TenantId: "acme", PageSize: 2, PageToken: token, Status: pb.JobStatus_JOB_STATUS_QUEUED})
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, j := range r.Jobs {
			seen[j.Id] = true
		}
		if token = r.NextPageToken; token == "" {
			break
		}
	}
	if len(seen) != 5 || pages != 3 {
		t.Errorf("saw %d jobs on %d pages, want 5 on 3", len(seen), pages)
	}
	_, err := c.ListJobs(ctx, &pb.ListJobsRequest{TenantId: "acme", PageToken: "bm9wZQ"})
	wantCode(t, "bad page token", err, codes.InvalidArgument)
	_, err = c.ListJobs(ctx, &pb.ListJobsRequest{TenantId: "acme", PageSize: 201})
	wantCode(t, "large page", err, codes.InvalidArgument)
}

// Rule 1: during an outage there must be errors, never false success, and the
// service must recover without a restart.
func TestDatabaseOutageIsNeverFalseSuccess(t *testing.T) {
	t.Parallel()
	c := setup(t)
	ctx := context.Background()
	ready := func() healthpb.HealthCheckResponse_ServingStatus {
		r, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{Service: pb.JobQueueService_ServiceDesc.ServiceName})
		if err != nil {
			t.Fatal(err)
		}
		return r.Status
	}
	if ready() != healthpb.HealthCheckResponse_SERVING {
		t.Fatal("not ready before the outage")
	}

	// Keep submitting while connections are cut under the requests.
	var (
		mu       sync.Mutex
		accepted []string
		failed   int
		codeSeen = map[codes.Code]int{}
		wg       sync.WaitGroup
	)
	stop := make(chan struct{})
	for range 8 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				r, err := c.SubmitJob(ctx, request(nil))
				mu.Lock()
				if err == nil {
					accepted = append(accepted, r.Job.Id)
				} else {
					failed++
					codeSeen[status.Code(err)]++
				}
				mu.Unlock()
			}
		})
	}
	time.Sleep(200 * time.Millisecond)
	restore := testdb.Cut(t, c.pool)
	time.Sleep(200 * time.Millisecond)
	if ready() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Error("still ready during the outage")
	}
	if r, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil || r.Status != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("liveness during the outage = %v, err=%v", r, err)
	}
	close(stop)
	wg.Wait()
	restore()

	if codeSeen[codes.Unavailable] != failed {
		t.Errorf("errors during the outage = %v, want only Unavailable", codeSeen)
	}
	if failed == 0 || len(accepted) == 0 {
		t.Fatalf("accepted=%d failed=%d, want some of each", len(accepted), failed)
	}
	if _, err := c.SubmitJob(ctx, request(nil)); err != nil {
		t.Errorf("did not recover: %v", err)
	}
	for _, id := range accepted {
		if _, err := c.GetJob(ctx, &pb.GetJobRequest{TenantId: "acme", JobId: id}); err != nil {
			t.Fatalf("accepted job %s: %v", id, err)
		}
	}
}

func TestRequestsAreTimed(t *testing.T) {
	t.Parallel()
	c, ctx := setup(t), context.Background()
	_, err := c.SubmitJob(ctx, request(nil))
	wantCode(t, "valid", err, codes.OK)
	_, err = c.SubmitJob(ctx, request(func(r *pb.SubmitJobRequest) { r.Type = "" }))
	wantCode(t, "invalid", err, codes.InvalidArgument)
	if _, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	// One series each for OK and InvalidArgument, and none for health checks.
	if n, err := testutil.GatherAndCount(c.reg, "jobqueue_api_request_seconds"); err != nil || n != 2 {
		t.Errorf("%d series, want 2 (err %v)", n, err)
	}
}

// Q-17: refusing must be clear to the client, leave other tenants alone, and
// not break the promise about repeated submissions.
func TestRateLimitOverTheWire(t *testing.T) {
	t.Parallel()
	f := setup(t)
	f.store.WithLimits(store.Limits{SubmitRate: 1})
	ctx := context.Background()
	keyed := request(func(r *pb.SubmitJobRequest) { r.IdempotencyKey = "k" })
	first, err := f.SubmitJob(ctx, keyed)
	wantCode(t, "first", err, codes.OK)
	if _, err := f.pool.Exec(ctx, `UPDATE tenants SET tokens = 0, refilled_at = now() + interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	_, err = f.SubmitJob(ctx, request(nil))
	wantCode(t, "over the limit", err, codes.ResourceExhausted)
	again, err := f.SubmitJob(ctx, keyed)
	wantCode(t, "repeat", err, codes.OK)
	if !again.GetDeduplicated() || again.GetJob().GetId() != first.GetJob().GetId() {
		t.Error("a repeat over the limit did not return the original job")
	}
	_, err = f.SubmitJob(ctx, request(func(r *pb.SubmitJobRequest) { r.TenantId = "globex" }))
	wantCode(t, "another tenant", err, codes.OK)
}
