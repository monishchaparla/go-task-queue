// Package store defines the storage contract for the queue. Every job state
// transition goes through a Store, so the delivery rules live in one place.
package store

import (
	"context"
	"errors"
	"time"
)

// Job states.
const (
	StateReady  = "ready"
	StateLeased = "leased"
	StateDone   = "done"
	StateDead   = "dead"
)

var (
	// ErrNotFound means no job has the given id.
	ErrNotFound = errors.New("job not found")
	// ErrStaleLease means the job exists but the caller's lease token is not
	// the current one (the lease expired and was taken back or re-leased, or
	// the job already finished). The caller must drop its result.
	ErrStaleLease = errors.New("stale lease token")
	// ErrNotDead is returned by Replay for a job that is not in the DLQ.
	ErrNotDead = errors.New("job is not dead")
)

// Job is a snapshot of one row of the jobs table.
type Job struct {
	ID             int64
	Queue          string
	Payload        []byte
	State          string
	Attempts       int
	MaxAttempts    int
	LeaseToken     string
	LeaseExpiresAt time.Time
	IdempotencyKey string
	LastError      string
	RunAt          time.Time
	CreatedAt      time.Time
	FinishedAt     time.Time
	// LeasedAt is the store clock at lease time; set only on jobs returned by Lease.
	LeasedAt time.Time
}

// EnqueueParams describes a new job.
type EnqueueParams struct {
	Queue          string
	Payload        []byte
	IdempotencyKey string    // optional; duplicates in the same queue return the existing job
	RunAt          time.Time // optional absolute run time
	Delay          time.Duration
	MaxAttempts    int
	BackoffBase    time.Duration
	BackoffCap     time.Duration
}

// NackResult says where a nacked job went.
type NackResult struct {
	State   string        // StateReady or StateDead
	RetryIn time.Duration // backoff applied when State is StateReady
}

// ReapResult counts expired leases handled by one Reap call.
type ReapResult struct {
	Requeued int
	Dead     int
}

// QueueStats is the per-queue state breakdown.
type QueueStats struct {
	Queue     string
	Ready     int64 // due now
	Scheduled int64 // ready but run_at in the future
	Leased    int64
	Done      int64
	Dead      int64
	// OldestReadyAge is how long the oldest due job has been waiting.
	OldestReadyAge time.Duration
}

// Store is the storage contract. Implementations must make each method a
// single atomic transition, and must use one clock (their own) for all lease
// and schedule comparisons.
type Store interface {
	// Enqueue inserts a job. With an idempotency key that already exists in
	// the queue it returns the existing id and created=false.
	Enqueue(ctx context.Context, p EnqueueParams) (id int64, created bool, err error)
	// Lease claims up to n due jobs, increments attempts and issues a fresh
	// lease token per job. Two callers never receive the same live lease.
	Lease(ctx context.Context, queue string, n int, visibility time.Duration) ([]Job, error)
	// Ack marks a leased job done if token is its current lease token. It
	// returns the enqueue-to-ack latency measured on the store clock.
	Ack(ctx context.Context, id int64, token string) (time.Duration, error)
	// Nack returns a leased job to ready with backoff, or to dead when its
	// attempts are exhausted.
	Nack(ctx context.Context, id int64, token, reason string) (NackResult, error)
	// Heartbeat extends a live lease to now+extend.
	Heartbeat(ctx context.Context, id int64, token string, extend time.Duration) (time.Time, error)
	// Reap handles up to limit expired leases. Safe to run concurrently.
	Reap(ctx context.Context, limit int) (ReapResult, error)
	Stats(ctx context.Context) ([]QueueStats, error)
	Get(ctx context.Context, id int64) (Job, error)
	ListDead(ctx context.Context, queue string, limit int) ([]Job, error)
	// Replay moves a dead job back to ready with attempts reset.
	Replay(ctx context.Context, id int64) error
	// Purge deletes up to limit done jobs finished more than olderThan ago.
	// Dead jobs are kept for inspection and replay.
	Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error)
	Close() error
}

// MaxBackoff is the upper bound of the full-jitter backoff applied after
// attempt number `attempt` (1-based) fails: min(cap, base * 2^(attempt-1)).
// The actual delay is uniform in [0, MaxBackoff).
func MaxBackoff(base, cap time.Duration, attempt int) time.Duration {
	d := base
	for i := 1; i < attempt; i++ {
		if d >= cap/2 {
			return cap
		}
		d *= 2
	}
	return min(d, cap)
}
