package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/devcerts"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
	"github.com/Jason-Lukose/distributed-job-queue/internal/testdb"
)

// bearer makes calls with exactly this authorization header.
func bearer(value string) context.Context {
	return metadata.NewOutgoingContext(context.Background(), metadata.Pairs("authorization", value))
}

func TestCallsNeedAValidKey(t *testing.T) {
	t.Parallel()
	c := setup(t)
	revoked, err := c.store.CreateKey(t.Context(), "acme", "old laptop")
	if err != nil {
		t.Fatal(err)
	}
	keys, err := c.store.ListKeys(t.Context(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.store.RevokeKey(t.Context(), keys[len(keys)-1].ID); err != nil {
		t.Fatal(err)
	}
	good := c.keys["acme"]
	hash := "" // what somebody who can read the database has
	if err := c.pool.QueryRow(t.Context(), `SELECT encode(key_hash, 'hex') FROM api_keys LIMIT 1`).Scan(&hash); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		ctx  context.Context
		want codes.Code
	}{
		"valid":            {bearer("Bearer " + good), codes.OK},
		"lower case":       {bearer("bearer " + good), codes.OK},
		"no header":        {metadata.NewOutgoingContext(context.Background(), metadata.MD{}), codes.Unauthenticated},
		"no scheme":        {bearer(good), codes.Unauthenticated},
		"empty key":        {bearer("Bearer "), codes.Unauthenticated},
		"wrong key":        {bearer("Bearer jq_wrong"), codes.Unauthenticated},
		"stored hash":      {bearer("Bearer " + hash), codes.Unauthenticated},
		"revoked":          {bearer("Bearer " + revoked), codes.Unauthenticated},
		"two keys at once": {metadata.AppendToOutgoingContext(bearer("Bearer "+good), "authorization", "Bearer "+good), codes.Unauthenticated},
	} {
		_, err := c.raw.ListJobs(tc.ctx, &pb.ListJobsRequest{})
		wantCode(t, name, err, tc.want)
	}
}

// Every method is found by reflection, so that a new one is covered too.
func TestAKeyWorksForItsOwnTenantOnly(t *testing.T) {
	t.Parallel()
	c := setup(t)
	theirs, err := c.SubmitJob(t.Context(), request(func(r *pb.SubmitJobRequest) { r.TenantId = "globex" }))
	if err != nil {
		t.Fatal(err)
	}
	acme := bearer("Bearer " + c.keys["acme"])
	client := reflect.ValueOf(c.raw)
	methods := pb.JobQueueService_ServiceDesc.Methods
	if len(methods) != 5 {
		t.Errorf("%d methods; check that each limits what it does to the caller's tenant", len(methods))
	}
	for _, m := range methods {
		call := client.MethodByName(m.MethodName)
		try := func(tenant string) error {
			req := reflect.New(call.Type().In(1).Elem())
			req.Elem().FieldByName("TenantId").SetString(tenant)
			if f := req.Elem().FieldByName("JobId"); f.IsValid() {
				f.SetString(theirs.Job.Id)
			}
			err, _ := call.Call([]reflect.Value{reflect.ValueOf(acme), req})[1].Interface().(error)
			return err
		}
		wantCode(t, m.MethodName+" naming another tenant", try("globex"), codes.PermissionDenied)
		if m.MethodName != "SubmitJob" && m.MethodName != "ListJobs" {
			wantCode(t, m.MethodName+" with another tenant's job", try(""), codes.NotFound)
		}
	}
	if n := len(pb.JobQueueService_ServiceDesc.Streams); n != 0 {
		t.Errorf("%d streaming methods; login covers only the others", n)
	}
	// Replaying is for dead jobs only, so it needs one to be refused properly.
	if _, err := c.pool.Exec(t.Context(), `UPDATE jobs SET status = 'dead', finished_at = now()`); err != nil {
		t.Fatal(err)
	}
	target := theirs.Job.Id
	_, err = c.raw.RetryJob(acme, &pb.RetryJobRequest{JobId: target})
	wantCode(t, "replay another tenant's dead job", err, codes.NotFound)
	// The status page names no tenant.
	globex := bearer("Bearer " + c.keys["globex"])
	_, err = c.raw.GetJob(globex, &pb.GetJobRequest{JobId: target})
	wantCode(t, "get own job", err, codes.OK)
	_, err = c.raw.RetryJob(globex, &pb.RetryJobRequest{JobId: target})
	wantCode(t, "replay own job", err, codes.OK)
	_, err = c.raw.CancelJob(globex, &pb.CancelJobRequest{JobId: target})
	wantCode(t, "cancel own job", err, codes.OK)

	mine, err := c.raw.SubmitJob(acme, &pb.SubmitJobRequest{Type: "checksum"})
	if err != nil || mine.Job.TenantId != "acme" {
		t.Errorf("submit = %v, err=%v, want a job of acme", mine, err)
	}
	list, err := c.raw.ListJobs(acme, &pb.ListJobsRequest{})
	if err != nil || len(list.Jobs) != 1 || list.Jobs[0].Id != mine.GetJob().GetId() {
		t.Errorf("list = %v, err=%v, want only acme's job", list, err)
	}
}

func TestRevokedKeysAreForgottenInTime(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	if err := store.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	s := store.New(pool)
	key, err := s.CreateKey(t.Context(), "acme", "")
	if err != nil {
		t.Fatal(err)
	}
	l, now := newLogin(s), time.Now()
	l.now = func() time.Time { return now }
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+key))
	if tenant, err := l.tenant(ctx); err != nil || tenant != "acme" {
		t.Fatalf("tenant = %q, err=%v", tenant, err)
	}
	keys, err := s.ListKeys(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RevokeKey(t.Context(), keys[0].ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(rememberKey - time.Second)
	if _, err := l.tenant(ctx); err != nil {
		t.Errorf("asked PostgreSQL again too soon: %v", err)
	}
	now = now.Add(2 * time.Second)
	_, err = l.tenant(ctx)
	wantCode(t, "after 30 seconds", err, codes.Unauthenticated)
}

// Wrong keys must not take the connections that real callers need.
func TestLookupsAreLimited(t *testing.T) {
	t.Parallel()
	c := setup(t)
	l := newLogin(c.store)
	for range maxLookups {
		l.lookups <- struct{}{}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer jq_wrong"))
	if _, err := l.tenant(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("one more lookup ran: %v", err)
	}
	<-l.lookups
	_, err := l.tenant(metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer jq_wrong")))
	wantCode(t, "with a free place", err, codes.Unauthenticated)
	if len(l.lookups) != maxLookups-1 {
		t.Error("a lookup did not give its place back")
	}
}

// No key may be in the logs, even when calls fail, nor in the database.
func TestKeysAreNeverWrittenDown(t *testing.T) {
	t.Parallel()
	c := setup(t)
	secret := c.keys["acme"]
	restore := testdb.Cut(t, c.pool)
	_, err := c.raw.ListJobs(bearer("Bearer "+secret), &pb.ListJobsRequest{})
	wantCode(t, "during an outage", err, codes.Unavailable)
	restore()
	if log := c.log.String(); !strings.Contains(log, "request failed") || strings.Contains(log, secret) {
		t.Errorf("want the failure in the log, without the key:\n%s", log)
	}
	rows, err := c.pool.Query(t.Context(), `SELECT k::text || encode(key_hash, 'escape') FROM api_keys k`)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(stored) == 0 {
		t.Fatalf("%d keys, err=%v", len(stored), err)
	}
	if strings.Contains(strings.Join(stored, "\n"), secret[3:]) {
		t.Error("the database holds a key")
	}
}

func TestOnlyTLSIsAccepted(t *testing.T) {
	t.Parallel()
	c := setup(t)
	other, err := devcerts.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	files, err := other.Write(t.TempDir(), "stranger", -1)
	if err != nil {
		t.Fatal(err)
	}
	stranger, err := files.Client()
	if err != nil {
		t.Fatal(err)
	}
	for name, creds := range map[string]credentials.TransportCredentials{
		"unencrypted": insecure.NewCredentials(),
		"unknown CA":  credentials.NewTLS(stranger),
		"old TLS":     credentials.NewTLS(&tls.Config{RootCAs: c.tls.RootCAs, MaxVersion: tls.VersionTLS12}), //nolint:gosec // must be refused
	} {
		conn, err := grpc.NewClient(c.addr, grpc.WithTransportCredentials(creds))
		if err != nil {
			t.Fatal(err)
		}
		_, err = pb.NewJobQueueServiceClient(conn).ListJobs(bearer("Bearer "+c.keys["acme"]), &pb.ListJobsRequest{})
		wantCode(t, name, err, codes.Unavailable)
		_ = conn.Close()
	}
}

// During an upgrade, clients of the old version still work.
func TestOldServerBelievesTheTenant(t *testing.T) {
	t.Parallel()
	c := setup(t)
	srv := New(c.store, []string{"checksum"}, slog.New(slog.NewTextHandler(io.Discard, nil)), prometheus.NewRegistry()).OldServer()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	old := pb.NewJobQueueServiceClient(conn)
	got, err := old.SubmitJob(t.Context(), request(nil))
	if err != nil || got.Job.TenantId != "acme" {
		t.Errorf("submit = %v, err=%v", got, err)
	}
	_, err = old.SubmitJob(t.Context(), &pb.SubmitJobRequest{Type: "checksum"})
	wantCode(t, "no tenant", err, codes.InvalidArgument)
}

// logBuffer may be written by the server while a test reads it.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
