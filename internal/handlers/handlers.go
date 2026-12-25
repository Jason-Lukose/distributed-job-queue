// Package handlers holds the work that jobs do. A job can run more than once,
// so every handler must be safe to repeat.
package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

// Job type names accepted by the API and the worker.
const (
	TypeChecksum     = "checksum"
	TypeFlaky        = "flaky"
	TypeHTTPCallback = "http_callback"
)

// Types lists every job type the system can run.
func Types() []string { return []string{TypeChecksum, TypeFlaky, TypeHTTPCallback} }

// Func does one attempt of a job. It must stop soon after ctx ends. Errors
// are retried unless wrapped with Permanent.
type Func func(ctx context.Context, job store.Job) error

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks an error that would happen again on every retry.
func Permanent(err error) error { return permanentError{err} }

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// decode reads a JSON payload strictly. A payload never changes between
// attempts, so a bad one is a permanent error.
func decode(payload []byte, into any) error {
	d := json.NewDecoder(bytes.NewReader(payload))
	d.DisallowUnknownFields()
	if err := d.Decode(into); err != nil {
		return Permanent(fmt.Errorf("invalid payload: %w", err))
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return Permanent(errors.New("invalid payload: extra data after the JSON object"))
	}
	return nil
}
