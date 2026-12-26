// Command keys manages API keys. It writes to PostgreSQL directly, so whoever
// can run it already controls the system.
//
//	keys create [-name laptop] <tenant>...  print a new key for each tenant
//	keys list [tenant]                      show keys, never the secrets
//	keys revoke <id>...                     end keys, within 30 seconds
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/Jason-Lukose/distributed-job-queue/internal/app"
	"github.com/Jason-Lukose/distributed-job-queue/internal/store"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "keys:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	usage := errors.New("use: keys create [-name <name>] <tenant>, or list [tenant], or revoke <id>")
	if len(args) == 0 {
		return usage
	}
	flags := flag.NewFlagSet("keys", flag.ContinueOnError)
	name := flags.String("name", "", "a note about who uses the key")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	rest := flags.Args()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := app.OpenDB(ctx, 1)
	if err != nil {
		return err
	}
	defer pool.Close()
	keys := store.New(pool)
	switch {
	case args[0] == "create" && len(rest) > 0:
		for _, tenant := range rest {
			secret, err := keys.CreateKey(ctx, tenant, *name)
			if err != nil {
				return err
			}
			// Only the key goes to stdout for one tenant, so that a script can
			// use it directly.
			if len(rest) == 1 {
				fmt.Fprintf(os.Stderr, "Key for tenant %q. It cannot be shown again:\n", tenant)
				fmt.Println(secret)
			} else {
				fmt.Println(tenant, secret)
			}
		}
		return nil
	case args[0] == "list" && len(rest) <= 1:
		list, err := keys.ListKeys(ctx, append(rest, "")[0])
		for _, k := range list {
			state := "active"
			if k.RevokedAt != nil {
				state = "revoked " + k.RevokedAt.UTC().Format(time.DateTime)
			}
			fmt.Printf("%s  %s  created %s  %s  %s\n", k.ID, k.TenantID, k.CreatedAt.UTC().Format(time.DateTime), state, k.Name)
		}
		return err
	case args[0] == "revoke" && len(rest) > 0:
		for _, id := range rest {
			if err := keys.RevokeKey(ctx, id); errors.Is(err, store.ErrNotFound) {
				return fmt.Errorf("%s: there is no such key", id)
			} else if err != nil {
				return fmt.Errorf("%s: %w", id, err)
			}
		}
		return nil
	}
	return usage
}
