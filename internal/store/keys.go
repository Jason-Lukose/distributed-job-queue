package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
)

var tenantPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// ValidTenant reports whether id may name a tenant.
func ValidTenant(id string) bool { return tenantPattern.MatchString(id) }

// Key describes an API key. The key itself is never stored.
type Key struct {
	ID, TenantID, Name string
	CreatedAt          time.Time
	RevokedAt          *time.Time
}

// keyPrefix lets people and secret scanners recognise a key.
const keyPrefix = "jq_"

// CreateKey makes a key that works for one tenant. The secret is returned only
// here: it cannot be read again.
func (s *Store) CreateKey(ctx context.Context, tenantID, name string) (secret string, err error) {
	if !ValidTenant(tenantID) {
		return "", errors.New("a tenant is 1 to 128 letters, digits, dots, dashes, or underscores")
	}
	random := make([]byte, 32)
	_, _ = rand.Read(random) // it never fails; see its documentation
	secret = keyPrefix + base64.RawURLEncoding.EncodeToString(random)
	hash := sha256.Sum256([]byte(secret))
	if _, err := s.pool.Exec(ctx, `INSERT INTO api_keys (tenant_id, name, key_hash) VALUES ($1, $2, $3)`,
		tenantID, name, hash[:]); err != nil {
		return "", fmt.Errorf("create key: %w", err)
	}
	return secret, nil
}

// KeyTenant returns the tenant of a key, given its SHA-256, or ErrNotFound if
// there is no such key or it was revoked.
func (s *Store) KeyTenant(ctx context.Context, hash [sha256.Size]byte) (string, error) {
	var tenant string
	err := s.pool.QueryRow(ctx, `SELECT tenant_id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL`, hash[:]).Scan(&tenant)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("look up key: %w", err)
	}
	return tenant, nil
}

// ListKeys returns the keys of one tenant, or of all if tenantID is empty.
func (s *Store) ListKeys(ctx context.Context, tenantID string) ([]Key, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, tenant_id, name, created_at, revoked_at FROM api_keys
		WHERE $1 IN ('', tenant_id) ORDER BY id`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("list keys: %w", err)
	}
	keys, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Key])
	if err != nil {
		return nil, fmt.Errorf("list keys: %w", err)
	}
	return keys, nil
}

// RevokeKey ends a key. API servers may still accept it for as long as they
// remember keys. Revoking twice keeps the first time.
func (s *Store) RevokeKey(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `UPDATE api_keys SET revoked_at = COALESCE(revoked_at, now()) WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("revoke key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
