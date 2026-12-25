package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

const (
	maxChecksumBytes = 1 << 30
	chunkBytes       = 1 << 16
)

type checksumPayload struct {
	Seed      uint64 `json:"seed"`
	SizeBytes int64  `json:"size_bytes"`
	// Optional. The attempt fails permanently if the result differs.
	ExpectSHA256 string `json:"expect_sha256"`
}

// Checksum is CPU-bound work: it hashes data generated from a seed.
func Checksum(ctx context.Context, job store.Job) error {
	var p checksumPayload
	if err := decode(job.Payload, &p); err != nil {
		return err
	}
	if p.SizeBytes < 0 || p.SizeBytes > maxChecksumBytes {
		return Permanent(fmt.Errorf("size_bytes must be between 0 and %d", maxChecksumBytes))
	}
	sum, err := checksum(ctx, p.Seed, p.SizeBytes)
	if err != nil {
		return err
	}
	if p.ExpectSHA256 != "" && p.ExpectSHA256 != sum {
		return Permanent(errors.New("checksum does not match expect_sha256"))
	}
	return nil
}

func checksum(ctx context.Context, seed uint64, size int64) (string, error) {
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	source := rand.NewChaCha8(key)
	h, buf := sha256.New(), make([]byte, chunkBytes)
	for size > 0 {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		n := min(size, chunkBytes)
		_, _ = source.Read(buf[:n]) // never fails
		h.Write(buf[:n])
		size -= n
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
