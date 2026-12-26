package tracing_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/api"
	"github.com/Jason-Lukose/distributed-job-queue/internal/handlers"
	"github.com/Jason-Lukose/distributed-job-queue/internal/ops"
	"github.com/Jason-Lukose/distributed-job-queue/internal/publisher"
	"github.com/Jason-Lukose/distributed-job-queue/internal/queue"
	"github.com/Jason-Lukose/distributed-job-queue/internal/scheduler"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testkafka"
	"github.com/Jason-Lukose/distributed-job-queue/internal/worker"
)

// Q-27: a delayed job that fails once goes through the API, PostgreSQL, the
// scheduler, Kafka, and a worker twice, all in the caller's trace.
func TestOneTraceFromSubmitToHandler(t *testing.T) {
	spans := tracetest.NewInMemoryExporter()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})

	pool, kafka := testdb.New(t), testkafka.WithTopic(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	s, log := store.New(pool), slog.New(slog.NewTextHandler(t.Output(), nil))
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	// The four services, wired together as in production.
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := api.New(s, []string{"test"}, log, ops.NewRegistry()).OldServer()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	producer, err := queue.NewProducer(kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	consumer, err := queue.NewConsumer(kafka, log)
	if err != nil {
		t.Fatal(err)
	}
	w := worker.New(worker.Config{
		ID: "w", Concurrency: 1, Lease: 10 * time.Second, Heartbeat: time.Second, RetryWait: 50 * time.Millisecond,
		ShutdownGrace: time.Second, StopGrace: time.Second, BackoffBase: time.Millisecond, BackoffMax: time.Millisecond,
	}, consumer, s, map[string]handlers.Func{"test": func(_ context.Context, j store.Job) error {
		if j.AttemptCount == 1 {
			return errors.New("busy: " + string(j.Payload))
		}
		return nil
	}}, log)
	for _, run := range []func(context.Context){
		publisher.New(s, producer, 20*time.Millisecond, time.Second, log).Run,
		scheduler.New(scheduler.Config{Tick: 50 * time.Millisecond, Elect: 50 * time.Millisecond}, pool, s, log).Run,
		w.Run,
	} {
		done := make(chan struct{})
		go func() { run(ctx); close(done) }()
		defer func() { cancel(); <-done }()
	}

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := pb.NewJobQueueServiceClient(conn)
	callCtx, root := otel.Tracer("test").Start(ctx, "client")
	resp, err := client.SubmitJob(callCtx, &pb.SubmitJobRequest{
		TenantId: "acme", Type: "test", Payload: []byte("secret"), RunAt: timestamppb.New(time.Now().Add(time.Second)),
	})
	root.End()
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]int{"jobqueue.v1.JobQueueService/SubmitJob": 2, "announce job": 2, "run test": 2}
	var got map[string]int
	for {
		got = map[string]int{}
		failed := 0
		for _, span := range spans.GetSpans() {
			if span.SpanContext.TraceID() != root.SpanContext().TraceID() {
				continue
			}
			got[span.Name]++
			if text := fmt.Sprint(span.Name, span.Attributes, span.Status, span.Events); strings.Contains(text, "secret") {
				t.Fatalf("the payload reached the trace: %s", text)
			}
			if span.Name == "run test" && span.Status.Code == codes.Error {
				failed++
			}
		}
		if got["run test"] == 2 && got["announce job"] == 2 {
			if failed != 1 {
				t.Errorf("%d failed runs in the trace, want 1", failed)
			}
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("job %s: spans in the caller's trace: %v, want %v", resp.GetJob().GetId(), got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for name, n := range want {
		if got[name] != n {
			t.Errorf("%d %q spans, want %d", got[name], name, n)
		}
	}
}
