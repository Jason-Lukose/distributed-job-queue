package api

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

type fixture struct {
	pb.JobQueueServiceClient
	health healthpb.HealthClient
	pool   *pgxpool.Pool
	store  *store.Store
}

func setup(t *testing.T) fixture {
	t.Helper()
	pool := testdb.New(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	s := store.New(pool)
	srv := NewServer(s, []string{"checksum", "flaky"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return fixture{pb.NewJobQueueServiceClient(conn), healthpb.NewHealthClient(conn), pool, s}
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
		"no tenant":          {func(r *pb.SubmitJobRequest) { r.TenantId = "" }, codes.InvalidArgument},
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
	jobs, err := c.store.Claim(ctx, "w", time.Minute, 1)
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

// Rule 1: with no database there must be an error, never success.
func TestDatabaseDownIsNeverSuccess(t *testing.T) {
	t.Parallel()
	c := setup(t)
	ctx := context.Background()
	jobs := pb.JobQueueService_ServiceDesc.ServiceName
	if r, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{Service: jobs}); err != nil || r.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v, err=%v", r, err)
	}
	c.pool.Close()
	_, err := c.SubmitJob(ctx, request(nil))
	wantCode(t, "submit", err, codes.Unavailable)
	if r, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{Service: jobs}); err != nil || r.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Errorf("readiness = %v, err=%v", r, err)
	}
	if r, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil || r.Status != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("liveness = %v, err=%v", r, err)
	}
}
