package postgres_test

import (
	"context"
	"testing"

	"github.com/monishchaparla/go-task-queue/internal/store/postgres"
	"github.com/monishchaparla/go-task-queue/internal/store/storetest"
	"github.com/monishchaparla/go-task-queue/internal/store/teststores"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, teststores.Postgres)
}

func TestMigrateIsIdempotent(t *testing.T) {
	s := teststores.Postgres(t).(*postgres.Store)
	defer s.Close()
	again, err := postgres.Open(context.Background(), s.Pool().Config().ConnConfig.ConnString())
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	again.Close()
}
