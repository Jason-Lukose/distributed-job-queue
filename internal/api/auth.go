package api

import (
	"context"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pb "github.com/Jason-Lukose/distributed-job-queue/gen/jobqueue/v1"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

const (
	// rememberKey is how long a server trusts a key without asking PostgreSQL
	// again, and so how long a revoked key can go on working.
	rememberKey = 30 * time.Second
	// maxRemembered bounds the memory used. Only valid keys are remembered, so
	// a caller cannot fill it by guessing.
	maxRemembered = 10_000
	// maxLookups is how many keys are looked up at once. Wrong keys always need
	// a lookup, so without this a flood of them would take the connections that
	// real callers need.
	maxLookups = 4
)

type tenantKey struct{}

// tenantOf returns the tenant that the call acts for. Handlers use this and
// never the request's own field.
func tenantOf(ctx context.Context) string {
	id, _ := ctx.Value(tenantKey{}).(string)
	return id
}

// tenantRequest is every request of the job service. Each names a tenant.
type tenantRequest interface{ GetTenantId() string }

// login turns the caller's API key into a tenant.
type login struct {
	store   *store.Store
	now     func() time.Time
	lookups chan struct{} // holds one item for each lookup in progress

	mu    sync.Mutex
	known map[[sha256.Size]byte]remembered // by the hash of the key
}

type remembered struct {
	tenant string
	until  time.Time
}

func newLogin(s *store.Store) *login {
	return &login{store: s, now: time.Now, lookups: make(chan struct{}, maxLookups), known: map[[sha256.Size]byte]remembered{}}
}

// intercept refuses calls without a valid key, and calls for another tenant.
func (l *login) intercept(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if !isJobService(info.FullMethod) {
		return next(ctx, req) // health checks
	}
	tenant, err := l.tenant(ctx)
	if err != nil {
		return nil, err
	}
	r, ok := req.(tenantRequest)
	if !ok {
		// A new method must not become reachable without this check.
		return nil, status.Error(codes.Internal, "request names no tenant")
	}
	if asked := r.GetTenantId(); asked != "" && asked != tenant {
		return nil, status.Error(codes.PermissionDenied, "this API key belongs to another tenant")
	}
	return next(context.WithValue(ctx, tenantKey{}, tenant), req)
}

func (l *login) tenant(ctx context.Context) (string, error) {
	refused := status.Error(codes.Unauthenticated, "a valid API key is required: send metadata \"authorization: Bearer <key>\"")
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) != 1 {
		return "", refused
	}
	scheme, key, _ := strings.Cut(values[0], " ")
	if !strings.EqualFold(scheme, "bearer") || key == "" {
		return "", refused
	}
	hash := sha256.Sum256([]byte(key))
	now := l.now()
	l.mu.Lock()
	k, ok := l.known[hash]
	l.mu.Unlock()
	if ok && now.Before(k.until) {
		return k.tenant, nil
	}
	tenant, err := l.lookUp(ctx, hash)
	if errors.Is(err, store.ErrNotFound) {
		return "", refused
	}
	if err != nil {
		return "", err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.known) >= maxRemembered {
		clear(l.known)
	}
	l.known[hash] = remembered{tenant, now.Add(rememberKey)}
	return tenant, nil
}

func (l *login) lookUp(ctx context.Context, hash [sha256.Size]byte) (string, error) {
	select {
	case l.lookups <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	defer func() { <-l.lookups }()
	return l.store.KeyTenant(ctx, hash)
}

// trust believes the tenant that the request names. See Service.OldServer.
func trust(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	if !isJobService(info.FullMethod) {
		return next(ctx, req)
	}
	r, ok := req.(tenantRequest)
	if !ok || !store.ValidTenant(r.GetTenantId()) {
		return nil, invalid("tenant_id must be 1 to 128 letters, digits, dots, dashes, or underscores")
	}
	return next(context.WithValue(ctx, tenantKey{}, r.GetTenantId()), req)
}

func isJobService(method string) bool {
	return strings.HasPrefix(method, "/"+pb.JobQueueService_ServiceDesc.ServiceName+"/")
}
