// Command certs makes the certificates that Docker Compose uses, each in a
// folder of its own under the one it is
// given. It does nothing if they already exist.
package main

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/Jason-Lukose/distributed-job-queue/internal/devcerts"
)

const appUser = 65532 // the user that our images run as

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: certs <folder>")
		os.Exit(2)
	}
	if err := run(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "make certificates:", err)
		os.Exit(1)
	}
}

func run(dir string) error {
	// Written last, so that an interrupted run starts again from the beginning.
	done := filepath.Join(dir, "done")
	if _, err := os.Stat(done); err == nil { //nolint:gosec // the operator chooses the folder
		return nil
	}
	ca, err := devcerts.NewCA()
	if err != nil {
		return err
	}
	for _, c := range []struct {
		name  string
		uid   int
		hosts []string
	}{
		{"postgres", 70, []string{"postgres"}},
		{"kafka", 1000, []string{"kafka", "localhost"}},
		{"api", appUser, []string{"api", "localhost", "127.0.0.1"}},
		// Proves to Kafka that a program is one of ours.
		{"client", appUser, nil},
	} {
		if _, err := ca.Write(filepath.Join(dir, c.name), c.name, c.uid, c.hosts...); err != nil {
			return err
		}
	}
	return os.WriteFile(done, nil, 0o600) //nolint:gosec // as above
}
