// Package open picks a store.Store implementation from a DSN.
package open

import (
	"context"
	"fmt"
	"strings"

	"github.com/monishchaparla/go-task-queue/internal/store"
	"github.com/monishchaparla/go-task-queue/internal/store/logstore"
	"github.com/monishchaparla/go-task-queue/internal/store/postgres"
)

// Store opens dsn:
//
//	postgres://... or postgresql://...  PostgreSQL
//	log:/path/to/dir                    append-only log store (fsync per write unless sync is "none")
//	memory                              in-memory, not durable
func Store(ctx context.Context, dsn, sync string) (store.Store, error) {
	switch {
	case strings.HasPrefix(dsn, "postgres://"), strings.HasPrefix(dsn, "postgresql://"):
		return postgres.Open(ctx, dsn)
	case strings.HasPrefix(dsn, "log:"):
		policy := logstore.SyncAlways
		switch sync {
		case "", "always":
		case "none":
			policy = logstore.SyncNone
		default:
			return nil, fmt.Errorf("unknown sync policy %q (want always or none)", sync)
		}
		return logstore.Open(logstore.Options{Dir: strings.TrimPrefix(dsn, "log:"), Sync: policy})
	case dsn == "memory":
		return logstore.Open(logstore.Options{})
	default:
		// Never echo the DSN: it may contain a password.
		return nil, fmt.Errorf("unsupported store DSN (want postgres://, log:DIR or memory)")
	}
}
