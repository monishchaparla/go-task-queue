// Package teststores provides fresh stores for tests.
package teststores

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/monishchaparla/go-task-queue/internal/store"
	"github.com/monishchaparla/go-task-queue/internal/store/logstore"
	"github.com/monishchaparla/go-task-queue/internal/store/postgres"
)

var schemaSeq atomic.Int64

// Postgres opens a store in a fresh schema of TEST_DATABASE_URL, dropped at
// cleanup. It skips the test when TEST_DATABASE_URL is unset (CI sets it).
func Postgres(t *testing.T) store.Store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping Postgres integration test")
	}
	ctx := context.Background()
	schema := fmt.Sprintf("t_%d_%d", time.Now().UnixNano(), schemaSeq.Add(1))
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if c, err := pgx.Connect(context.Background(), dsn); err == nil {
			_, _ = c.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
			c.Close(context.Background())
		}
	})
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	s, err := postgres.Open(ctx, dsn+sep+"search_path="+schema)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Memory returns an in-memory log store.
func Memory(t *testing.T) store.Store {
	s, err := logstore.Open(logstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// All lists the factories higher-level tests run against.
var All = map[string]func(*testing.T) store.Store{"memory": Memory, "postgres": Postgres}
