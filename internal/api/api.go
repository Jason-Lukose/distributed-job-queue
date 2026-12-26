// Package api serves the gRPC interface.
package api

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc/filters"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/tracing"
)

// Limits on what a client may ask for.
const (
	MaxPayloadBytes = 256 * 1024
	maxKeyBytes     = 255
	maxAttempts     = 25
	defaultAttempts = 5
	minTimeout      = 100 * time.Millisecond
	maxTimeout      = time.Hour
	defaultTimeout  = time.Minute
	maxDelay        = 365 * 24 * time.Hour
	defaultPage     = 50
	maxPage         = 200
	requestTimeout  = 10 * time.Second
	// Room for the largest payload, so an oversized one gets a clear error.
	maxMessageBytes = 1 << 20
	maxHeaderBytes  = 16 << 10
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)

type server struct {
	pb.UnimplementedJobQueueServiceServer
	store *store.Store
	types []string
}

// Service is the job service. It can be served in more than one way.
type Service struct {
	store   *store.Store
	types   []string
	log     *slog.Logger
	seconds *prometheus.HistogramVec
}

// New returns a Service that accepts the given job types.
func New(s *store.Store, types []string, log *slog.Logger, reg prometheus.Registerer) *Service {
	seconds := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "jobqueue_api_request_seconds", Help: "Time to answer a request, by method and gRPC code.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .075, .1, .15, .25, .5, 1, 2.5, 5, 10},
	}, []string{"method", "code"})
	reg.MustRegister(seconds)
	return &Service{store: s, types: types, log: log, seconds: seconds}
}

// Server returns a gRPC server that requires TLS and an API key.
func (s *Service) Server(cfg *tls.Config) *grpc.Server {
	return s.server(newLogin(s.store).intercept, grpc.Creds(credentials.NewTLS(cfg)))
}

// OldServer returns a gRPC server without TLS or login, as every version before
// Milestone 5 had. It believes whatever tenant a caller names. It exists only so
// that clients keep working while a system is upgraded.
func (s *Service) OldServer() *grpc.Server { return s.server(trust) }

func (s *Service) server(who grpc.UnaryServerInterceptor, extra ...grpc.ServerOption) *grpc.Server {
	g := grpc.NewServer(append(extra,
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.MaxHeaderListSize(maxHeaderBytes),
		// Clients look up addresses only when they connect, so without this
		// they would never find a replica added later.
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: 5 * time.Minute, MaxConnectionAgeGrace: time.Minute}),
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(filters.Not(filters.HealthCheck())))),
		grpc.ChainUnaryInterceptor(measure(s.seconds), intercept(s.log), who),
	)...)
	pb.RegisterJobQueueServiceServer(g, &server{store: s.store, types: s.types})
	healthpb.RegisterHealthServer(g, &health{store: s.store})
	return g
}

// measure times each request except health checks, which would drown the rest.
func measure(seconds *prometheus.HistogramVec) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		method, ours := strings.CutPrefix(info.FullMethod, "/"+pb.JobQueueService_ServiceDesc.ServiceName+"/")
		if !ours {
			return next(ctx, req)
		}
		start := time.Now()
		resp, err := next(ctx, req)
		seconds.WithLabelValues(method, status.Code(err).String()).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

// intercept limits each request's time, survives panics, and turns every error
// into a gRPC status in one place.
func intercept(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (resp any, err error) {
		ctx, cancel := context.WithTimeout(ctx, requestTimeout)
		defer cancel()
		defer func() {
			if r := recover(); r != nil {
				log.Error("panic", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		resp, err = next(ctx, req)
		if err == nil {
			return resp, nil
		}
		mapped := toStatus(err)
		if c := status.Code(mapped); c == codes.Internal || c == codes.Unavailable {
			log.Error("request failed", "method", info.FullMethod, "code", c, "error", err)
		}
		return nil, mapped
	}
}

func toStatus(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	// The job may or may not have been stored; the key makes a retry safe.
	unavailable := status.Error(codes.Unavailable, "database unavailable; retry with the same idempotency key")
	switch {
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, store.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, store.ErrWrongState):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, store.ErrTooFast):
		return status.Error(codes.ResourceExhausted, err.Error()+"; try again in a moment")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "request timed out")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request cancelled")
	// Whatever the reason, a failure to connect means nothing ran.
	case errors.As(err, &connectErr):
		return unavailable
	// Classes 08, 53, and 57 mean the server is unreachable, full, or stopping.
	case errors.As(err, &pgErr) && !slices.Contains([]string{"08", "53", "57"}, pgErr.Code[:2]):
		return status.Error(codes.Internal, "internal error")
	default:
		return unavailable
	}
}

func invalid(format string, args ...any) error {
	return status.Error(codes.InvalidArgument, fmt.Sprintf(format, args...))
}

func (s *server) SubmitJob(ctx context.Context, r *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error) {
	n, err := s.newJob(r)
	n.TenantID = tenantOf(ctx)
	if err != nil {
		return nil, err
	}
	n.TraceParent = tracing.Parent(ctx)
	job, duplicate, err := s.store.Submit(ctx, n)
	if err != nil {
		return nil, err
	}
	return &pb.SubmitJobResponse{Job: toProto(job), Deduplicated: duplicate}, nil
}

func (s *server) newJob(r *pb.SubmitJobRequest) (store.NewJob, error) {
	n := store.NewJob{
		Type: r.GetType(), Payload: r.GetPayload(), IdempotencyKey: r.GetIdempotencyKey(),
		Priority: int16(pb.JobPriority_JOB_PRIORITY_NORMAL), MaxAttempts: defaultAttempts, Timeout: defaultTimeout,
	}
	if !slices.Contains(s.types, n.Type) {
		return n, invalid("type must be one of: %s", strings.Join(s.types, ", "))
	}
	if len(n.Payload) > MaxPayloadBytes {
		return n, invalid("payload is %d bytes; the limit is %d", len(n.Payload), MaxPayloadBytes)
	}
	if len(n.IdempotencyKey) > maxKeyBytes || strings.ContainsRune(n.IdempotencyKey, 0) {
		return n, invalid("idempotency_key must be at most %d bytes, without NUL", maxKeyBytes)
	}
	switch p := r.GetPriority(); p {
	case pb.JobPriority_JOB_PRIORITY_UNSPECIFIED:
	case pb.JobPriority_JOB_PRIORITY_LOW, pb.JobPriority_JOB_PRIORITY_NORMAL, pb.JobPriority_JOB_PRIORITY_HIGH:
		n.Priority = int16(p)
	default:
		return n, invalid("unknown priority")
	}
	if a := r.GetMaxAttempts(); a != 0 {
		if a < 0 || a > maxAttempts {
			return n, invalid("max_attempts must be between 1 and %d", maxAttempts)
		}
		n.MaxAttempts = a
	}
	if t := r.GetTimeout(); t != nil {
		n.Timeout = t.AsDuration()
		if !t.IsValid() || n.Timeout < minTimeout || n.Timeout > maxTimeout {
			return n, invalid("timeout must be between %s and %s", minTimeout, maxTimeout)
		}
	}
	if t := r.GetRunAt(); t != nil {
		at := t.AsTime()
		if !t.IsValid() || at.Year() < 2000 || time.Until(at) > maxDelay {
			return n, invalid("run_at must be a valid time within a year")
		}
		n.RunAt = &at
	}
	return n, nil
}

func (s *server) GetJob(ctx context.Context, r *pb.GetJobRequest) (*pb.GetJobResponse, error) {
	if err := checkTarget(r); err != nil {
		return nil, err
	}
	job, err := s.store.Get(ctx, tenantOf(ctx), r.GetJobId())
	if err != nil {
		return nil, err
	}
	attempts, err := s.store.Attempts(ctx, job.ID)
	if err != nil {
		return nil, err
	}
	resp := &pb.GetJobResponse{Job: toProto(job)}
	for _, a := range attempts {
		resp.Attempts = append(resp.Attempts, &pb.JobAttempt{
			FencingToken: a.FencingToken, WorkerId: a.WorkerID, Outcome: a.Outcome, Error: a.Error,
			StartedAt: timestamppb.New(a.StartedAt), FinishedAt: optionalTime(a.FinishedAt),
		})
	}
	return resp, nil
}

func (s *server) ListJobs(ctx context.Context, r *pb.ListJobsRequest) (*pb.ListJobsResponse, error) {
	size := int(r.GetPageSize())
	switch {
	case size == 0:
		size = defaultPage
	case size < 0 || size > maxPage:
		return nil, invalid("page_size must be between 1 and %d", maxPage)
	}
	var want store.Status
	if r.GetStatus() != pb.JobStatus_JOB_STATUS_UNSPECIFIED {
		for name, value := range statuses {
			if value == r.GetStatus() {
				want = name
			}
		}
		if want == "" {
			return nil, invalid("unknown status")
		}
	}
	before, err := base64.RawURLEncoding.DecodeString(r.GetPageToken())
	if err != nil || (len(before) > 0 && !uuidPattern.Match(before)) {
		return nil, invalid("page_token is not valid")
	}
	// Ask for one extra to learn whether another page exists.
	jobs, err := s.store.List(ctx, tenantOf(ctx), want, string(before), size+1)
	if err != nil {
		return nil, err
	}
	resp := &pb.ListJobsResponse{}
	if len(jobs) > size {
		jobs = jobs[:size]
		resp.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(jobs[size-1].ID))
	}
	for _, j := range jobs {
		resp.Jobs = append(resp.Jobs, toProto(j))
	}
	return resp, nil
}

func (s *server) CancelJob(ctx context.Context, r *pb.CancelJobRequest) (*pb.CancelJobResponse, error) {
	if err := checkTarget(r); err != nil {
		return nil, err
	}
	job, err := s.store.Cancel(ctx, tenantOf(ctx), r.GetJobId())
	if err != nil {
		return nil, err
	}
	return &pb.CancelJobResponse{Job: toProto(job)}, nil
}

func (s *server) RetryJob(ctx context.Context, r *pb.RetryJobRequest) (*pb.RetryJobResponse, error) {
	if err := checkTarget(r); err != nil {
		return nil, err
	}
	job, err := s.store.Replay(ctx, tenantOf(ctx), r.GetJobId())
	if err != nil {
		return nil, err
	}
	return &pb.RetryJobResponse{Job: toProto(job)}, nil
}

func checkTarget(r interface{ GetJobId() string }) error {
	if !uuidPattern.MatchString(r.GetJobId()) {
		return invalid("job_id must be a UUID")
	}
	return nil
}

var statuses = map[store.Status]pb.JobStatus{
	store.StatusQueued:    pb.JobStatus_JOB_STATUS_QUEUED,
	store.StatusRunning:   pb.JobStatus_JOB_STATUS_RUNNING,
	store.StatusSucceeded: pb.JobStatus_JOB_STATUS_SUCCEEDED,
	store.StatusDead:      pb.JobStatus_JOB_STATUS_DEAD,
	store.StatusCancelled: pb.JobStatus_JOB_STATUS_CANCELLED,
}

func toProto(j store.Job) *pb.Job {
	return &pb.Job{
		Id: j.ID, TenantId: j.TenantID, Type: j.Type, Payload: j.Payload,
		Priority: pb.JobPriority(j.Priority), Status: statuses[j.Status],
		AttemptCount: j.AttemptCount, MaxAttempts: j.MaxAttempts,
		RunAt: timestamppb.New(j.RunAt), Timeout: durationpb.New(j.Timeout),
		CreatedAt: timestamppb.New(j.CreatedAt), UpdatedAt: timestamppb.New(j.UpdatedAt),
		FinishedAt: optionalTime(j.FinishedAt), LastError: j.LastError,
	}
}

func optionalTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// health answers two questions. The empty service name asks whether the process
// is alive; naming the job service asks whether it can reach PostgreSQL. Keeping
// them apart means a database outage does not get healthy servers restarted.
type health struct {
	healthpb.UnimplementedHealthServer
	store *store.Store
}

func (h *health) Check(ctx context.Context, r *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	state := healthpb.HealthCheckResponse_SERVING
	switch r.GetService() {
	case "":
	case pb.JobQueueService_ServiceDesc.ServiceName:
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if h.store.Ping(ctx) != nil {
			state = healthpb.HealthCheckResponse_NOT_SERVING
		}
	default:
		return nil, status.Error(codes.NotFound, "unknown service")
	}
	return &healthpb.HealthCheckResponse{Status: state}, nil
}
