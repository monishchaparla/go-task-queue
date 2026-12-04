// Package storetest is a conformance suite every store.Store must pass. Each
// failure mode from the README failure table that a store can show on its
// own has a test here.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/monishchaparla/go-task-queue/internal/store"
)

// Factory returns a fresh, empty store for one test.
type Factory func(t *testing.T) store.Store

func params(queue string) store.EnqueueParams {
	return store.EnqueueParams{Queue: queue, Payload: []byte("x"), MaxAttempts: 3, BackoffBase: 10 * time.Millisecond, BackoffCap: 100 * time.Millisecond}
}

// Run runs the whole suite.
func Run(t *testing.T, newStore Factory) {
	tests := map[string]func(*testing.T, store.Store){
		"EnqueueLeaseAck":       testEnqueueLeaseAck,
		"CompetingConsumers":    testCompetingConsumers,
		"StaleAckAfterReLease":  testStaleAckAfterReLease,
		"HeartbeatKeepsLease":   testHeartbeatKeepsLease,
		"NackBackoffThenDead":   testNackBackoffThenDead,
		"ReapExhaustedGoesDead": testReapExhaustedGoesDead,
		"IdempotentEnqueue":     testIdempotentEnqueue,
		"DelayedNeverEarly":     testDelayedNeverEarly,
		"PurgeKeepsDead":        testPurgeKeepsDead,
		"ConcurrentReapers":     testConcurrentReapers,
		"StatsAndUnknownIDs":    testStatsAndUnknownIDs,
		"QueuesAreIsolated":     testQueuesAreIsolated,
	}
	for name, fn := range tests {
		t.Run(name, func(t *testing.T) {
			s := newStore(t)
			t.Cleanup(func() { s.Close() })
			fn(t, s)
		})
	}
}

type result[T any] struct {
	v   T
	err error
}

// r wraps a (value, error) pair so tests can write r(s.Get(ctx, id)).must(t).
func r[T any](v T, err error) result[T] { return result[T]{v, err} }

func (x result[T]) must(t *testing.T) T {
	t.Helper()
	if x.err != nil {
		t.Fatal(x.err)
	}
	return x.v
}

func enqueue(t *testing.T, s store.Store, p store.EnqueueParams) int64 {
	t.Helper()
	id, created, err := s.Enqueue(context.Background(), p)
	if err != nil || !created {
		t.Fatalf("enqueue: id=%d created=%v err=%v", id, created, err)
	}
	return id
}

func leaseOne(t *testing.T, s store.Store, queue string, vis time.Duration) store.Job {
	t.Helper()
	jobs := r(s.Lease(context.Background(), queue, 1, vis)).must(t)
	if len(jobs) != 1 {
		t.Fatalf("lease: got %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

func testEnqueueLeaseAck(t *testing.T, s store.Store) {
	ctx := context.Background()
	id := enqueue(t, s, params("q"))
	j := leaseOne(t, s, "q", time.Minute)
	if j.ID != id || j.Attempts != 1 || j.State != store.StateLeased || j.LeaseToken == "" || string(j.Payload) != "x" {
		t.Fatalf("unexpected leased job %+v", j)
	}
	if !j.LeaseExpiresAt.After(j.LeasedAt) {
		t.Fatalf("lease expiry %v not after lease time %v", j.LeaseExpiresAt, j.LeasedAt)
	}
	if more := r(s.Lease(ctx, "q", 10, time.Minute)).must(t); len(more) != 0 {
		t.Fatalf("leased job handed out twice: %+v", more)
	}
	r(s.Ack(ctx, id, j.LeaseToken)).must(t)
	got := r(s.Get(ctx, id)).must(t)
	if got.State != store.StateDone || got.FinishedAt.IsZero() {
		t.Fatalf("after ack: %+v", got)
	}
	if _, err := s.Ack(ctx, id, j.LeaseToken); !errors.Is(err, store.ErrStaleLease) {
		t.Fatalf("second ack: got %v, want ErrStaleLease", err)
	}
}

// Competing consumers never hold the same live lease.
func testCompetingConsumers(t *testing.T, s store.Store) {
	ctx := context.Background()
	const jobs, consumers = 400, 8
	for i := 0; i < jobs; i++ {
		enqueue(t, s, params("cc"))
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	errs := make(chan error, consumers)
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				got, err := s.Lease(ctx, "cc", 7, time.Minute)
				if err != nil {
					errs <- err
					return
				}
				if len(got) == 0 {
					return
				}
				if len(got) > 7 {
					errs <- fmt.Errorf("Lease(n=7) returned %d jobs", len(got))
					return
				}
				mu.Lock()
				for _, j := range got {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(seen) != jobs {
		t.Fatalf("leased %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %d leased %d times while its lease was live", id, n)
		}
	}
}

// A slow worker whose lease expired and was re-leased cannot Ack, Nack or
// Heartbeat with its old token.
func testStaleAckAfterReLease(t *testing.T, s store.Store) {
	ctx := context.Background()
	id := enqueue(t, s, store.EnqueueParams{Queue: "q", Payload: []byte("x"), MaxAttempts: 5})
	old := leaseOne(t, s, "q", 30*time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	if res := r(s.Reap(ctx, 100)).must(t); res.Requeued != 1 {
		t.Fatalf("reap: %+v, want 1 requeued", res)
	}
	cur := leaseOne(t, s, "q", time.Minute)
	if cur.ID != id || cur.LeaseToken == old.LeaseToken || cur.Attempts != 2 {
		t.Fatalf("re-lease: %+v", cur)
	}
	if _, err := s.Ack(ctx, id, old.LeaseToken); !errors.Is(err, store.ErrStaleLease) {
		t.Fatalf("late ack: got %v, want ErrStaleLease", err)
	}
	if _, err := s.Nack(ctx, id, old.LeaseToken, "x"); !errors.Is(err, store.ErrStaleLease) {
		t.Fatalf("late nack: got %v, want ErrStaleLease", err)
	}
	if _, err := s.Heartbeat(ctx, id, old.LeaseToken, time.Minute); !errors.Is(err, store.ErrStaleLease) {
		t.Fatalf("late heartbeat: got %v, want ErrStaleLease", err)
	}
	if _, err := s.Ack(ctx, id, "not-a-token"); !errors.Is(err, store.ErrStaleLease) {
		t.Fatalf("garbage token: got %v, want ErrStaleLease", err)
	}
	r(s.Ack(ctx, id, cur.LeaseToken)).must(t)
	if got := r(s.Get(ctx, id)).must(t); got.State != store.StateDone || got.LeaseToken != cur.LeaseToken {
		t.Fatalf("done job should keep the acking token: %+v", got)
	}
}

func testHeartbeatKeepsLease(t *testing.T, s store.Store) {
	ctx := context.Background()
	id := enqueue(t, s, params("q"))
	j := leaseOne(t, s, "q", 100*time.Millisecond)
	for i := 0; i < 6; i++ {
		time.Sleep(40 * time.Millisecond)
		exp := r(s.Heartbeat(ctx, id, j.LeaseToken, 100*time.Millisecond)).must(t)
		if !exp.After(j.LeaseExpiresAt) {
			t.Fatalf("heartbeat did not extend: %v <= %v", exp, j.LeaseExpiresAt)
		}
		if res := r(s.Reap(ctx, 100)).must(t); res != (store.ReapResult{}) {
			t.Fatalf("reaped a heartbeating job: %+v", res)
		}
	}
	r(s.Ack(ctx, id, j.LeaseToken)).must(t)
}

// A poison job is retried with growing full-jitter delays, then dead-lettered
// with its last error and attempt count; replay makes it runnable again.
func testNackBackoffThenDead(t *testing.T, s store.Store) {
	ctx := context.Background()
	p := store.EnqueueParams{Queue: "poison", Payload: []byte("x"), MaxAttempts: 4, BackoffBase: 20 * time.Millisecond, BackoffCap: 50 * time.Millisecond}
	id := enqueue(t, s, p)
	for attempt := 1; attempt <= p.MaxAttempts; attempt++ {
		var j store.Job
		deadline := time.Now().Add(2 * time.Second)
		for {
			jobs := r(s.Lease(ctx, "poison", 1, time.Minute)).must(t)
			if len(jobs) == 1 {
				j = jobs[0]
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("attempt %d never became leaseable", attempt)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if j.Attempts != attempt {
			t.Fatalf("attempts = %d, want %d", j.Attempts, attempt)
		}
		res := r(s.Nack(ctx, id, j.LeaseToken, fmt.Sprintf("boom %d", attempt))).must(t)
		if attempt < p.MaxAttempts {
			bound := store.MaxBackoff(p.BackoffBase, p.BackoffCap, attempt)
			if res.State != store.StateReady || res.RetryIn < 0 || res.RetryIn > bound {
				t.Fatalf("attempt %d: %+v, want ready with delay in [0,%v]", attempt, res, bound)
			}
		} else if res.State != store.StateDead {
			t.Fatalf("last attempt: %+v, want dead", res)
		}
	}
	got := r(s.Get(ctx, id)).must(t)
	if got.State != store.StateDead || got.Attempts != 4 || got.LastError != "boom 4" || got.FinishedAt.IsZero() {
		t.Fatalf("dead job: %+v", got)
	}
	if more := r(s.Lease(ctx, "poison", 10, time.Minute)).must(t); len(more) != 0 {
		t.Fatalf("dead job was leased: %+v", more)
	}
	dead := r(s.ListDead(ctx, "poison", 10)).must(t)
	if len(dead) != 1 || dead[0].ID != id {
		t.Fatalf("ListDead: %+v", dead)
	}
	if err := s.Replay(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := s.Replay(ctx, id); !errors.Is(err, store.ErrNotDead) {
		t.Fatalf("replay of a ready job: got %v, want ErrNotDead", err)
	}
	j := leaseOne(t, s, "poison", time.Minute)
	if j.ID != id || j.Attempts != 1 {
		t.Fatalf("replayed job: %+v", j)
	}
	// The backoff bound itself grows and is capped.
	if store.MaxBackoff(p.BackoffBase, p.BackoffCap, 1) != 20*time.Millisecond ||
		store.MaxBackoff(p.BackoffBase, p.BackoffCap, 2) != 40*time.Millisecond ||
		store.MaxBackoff(p.BackoffBase, p.BackoffCap, 3) != 50*time.Millisecond ||
		store.MaxBackoff(p.BackoffBase, p.BackoffCap, 60) != 50*time.Millisecond {
		t.Fatal("MaxBackoff is not min(cap, base*2^(attempt-1))")
	}
}

// A worker that dies on its last allowed attempt: the reaper dead-letters the job.
func testReapExhaustedGoesDead(t *testing.T, s store.Store) {
	ctx := context.Background()
	id := enqueue(t, s, store.EnqueueParams{Queue: "q", Payload: []byte("x"), MaxAttempts: 1})
	leaseOne(t, s, "q", 20*time.Millisecond)
	time.Sleep(60 * time.Millisecond)
	if res := r(s.Reap(ctx, 100)).must(t); res.Dead != 1 || res.Requeued != 0 {
		t.Fatalf("reap: %+v", res)
	}
	got := r(s.Get(ctx, id)).must(t)
	if got.State != store.StateDead || got.Attempts != 1 || got.LastError != "lease expired" {
		t.Fatalf("got %+v", got)
	}
}

// Many producers retrying the same enqueue produce exactly one job.
func testIdempotentEnqueue(t *testing.T, s store.Store) {
	ctx := context.Background()
	const producers = 32
	ids := make([]int64, producers)
	created := make([]bool, producers)
	errs := make([]error, producers)
	var wg sync.WaitGroup
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := params("idem")
			p.IdempotencyKey = "order-42"
			ids[i], created[i], errs[i] = s.Enqueue(ctx, p)
		}()
	}
	wg.Wait()
	nCreated := 0
	for i := range ids {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("producer %d got id %d, producer 0 got %d", i, ids[i], ids[0])
		}
		if created[i] {
			nCreated++
		}
	}
	if nCreated != 1 {
		t.Fatalf("%d producers created the job, want exactly 1", nCreated)
	}
	// Same key in another queue is a different job.
	p := params("idem-other")
	p.IdempotencyKey = "order-42"
	if id := enqueue(t, s, p); id == ids[0] {
		t.Fatal("idempotency key leaked across queues")
	}
	st := r(s.Stats(ctx)).must(t)
	if len(st) != 2 || st[0].Ready != 1 {
		t.Fatalf("stats: %+v", st)
	}
}

func testDelayedNeverEarly(t *testing.T, s store.Store) {
	ctx := context.Background()
	p := params("delayed")
	p.Delay = 250 * time.Millisecond
	id := enqueue(t, s, p)
	created := r(s.Get(ctx, id)).must(t)
	if st := r(s.Stats(ctx)).must(t); st[0].Scheduled != 1 || st[0].Ready != 0 {
		t.Fatalf("stats: %+v", st)
	}
	for {
		jobs := r(s.Lease(ctx, "delayed", 1, time.Minute)).must(t)
		if len(jobs) == 1 {
			if jobs[0].LeasedAt.Before(created.RunAt) {
				t.Fatalf("leased at %v, before run_at %v", jobs[0].LeasedAt, created.RunAt)
			}
			return
		}
		if time.Since(created.CreatedAt) > 5*time.Second {
			t.Fatal("delayed job never became due")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func testPurgeKeepsDead(t *testing.T, s store.Store) {
	ctx := context.Background()
	done := enqueue(t, s, params("q"))
	j := leaseOne(t, s, "q", time.Minute)
	r(s.Ack(ctx, done, j.LeaseToken)).must(t)
	dead := enqueue(t, s, store.EnqueueParams{Queue: "q", Payload: []byte("x"), MaxAttempts: 1})
	j = leaseOne(t, s, "q", time.Minute)
	r(s.Nack(ctx, dead, j.LeaseToken, "fail")).must(t)
	if n := r(s.Purge(ctx, time.Hour, 100)).must(t); n != 0 {
		t.Fatalf("purged %d jobs younger than the window", n)
	}
	time.Sleep(30 * time.Millisecond)
	if n := r(s.Purge(ctx, 10*time.Millisecond, 100)).must(t); n != 1 {
		t.Fatalf("purged %d, want 1", n)
	}
	if _, err := s.Get(ctx, done); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("done job still present: %v", err)
	}
	if got := r(s.Get(ctx, dead)).must(t); got.State != store.StateDead {
		t.Fatalf("dead job: %+v", got)
	}
}

// Reapers on several replicas run at once; each expired lease is handled
// exactly once, so attempt counts do not jump.
func testConcurrentReapers(t *testing.T, s store.Store) {
	ctx := context.Background()
	const jobs = 100
	for i := 0; i < jobs; i++ {
		enqueue(t, s, store.EnqueueParams{Queue: "r", Payload: []byte("x"), MaxAttempts: 5})
	}
	if got := r(s.Lease(ctx, "r", jobs, 20*time.Millisecond)).must(t); len(got) != jobs {
		t.Fatalf("leased %d", len(got))
	}
	time.Sleep(60 * time.Millisecond)
	var wg sync.WaitGroup
	var mu sync.Mutex
	total := 0
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				rr, err := s.Reap(ctx, 7)
				if err != nil {
					t.Error(err)
					return
				}
				if rr.Requeued+rr.Dead == 0 {
					return
				}
				if rr.Requeued+rr.Dead > 7 {
					t.Errorf("Reap(limit=7) handled %d", rr.Requeued+rr.Dead)
				}
				mu.Lock()
				total += rr.Requeued + rr.Dead
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if total != jobs {
		t.Fatalf("reapers handled %d expirations, want %d", total, jobs)
	}
	// Backoff base is 0 here, so every requeued job is due immediately.
	got := r(s.Lease(ctx, "r", jobs, time.Minute)).must(t)
	if len(got) != jobs {
		t.Fatalf("only %d jobs leaseable after reap", len(got))
	}
	for _, j := range got {
		if j.Attempts != 2 {
			t.Fatalf("job %d attempts = %d, want 2", j.ID, j.Attempts)
		}
	}
}

func testStatsAndUnknownIDs(t *testing.T, s store.Store) {
	ctx := context.Background()
	if st := r(s.Stats(ctx)).must(t); len(st) != 0 {
		t.Fatalf("empty store stats: %+v", st)
	}
	a := enqueue(t, s, params("s"))
	enqueue(t, s, params("s"))
	enqueue(t, s, params("s"))
	j := leaseOne(t, s, "s", time.Minute)
	if j.ID != a {
		t.Fatalf("lease order: got %d, want oldest %d", j.ID, a)
	}
	leaseOne(t, s, "s", time.Minute)
	r(s.Ack(ctx, a, j.LeaseToken)).must(t)
	st := r(s.Stats(ctx)).must(t)
	if len(st) != 1 || st[0].Queue != "s" || st[0].Ready != 1 || st[0].Leased != 1 || st[0].Done != 1 || st[0].Dead != 0 {
		t.Fatalf("stats: %+v", st)
	}
	if st[0].OldestReadyAge < 0 || st[0].OldestReadyAge > time.Minute {
		t.Fatalf("oldest ready age: %v", st[0].OldestReadyAge)
	}
	const missing = 1 << 40
	if _, err := s.Ack(ctx, missing, "t"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("ack unknown: %v", err)
	}
	if _, err := s.Get(ctx, missing); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("get unknown: %v", err)
	}
	if err := s.Replay(ctx, missing); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("replay unknown: %v", err)
	}
}

func testQueuesAreIsolated(t *testing.T, s store.Store) {
	ctx := context.Background()
	enqueue(t, s, params("a"))
	// A nil payload is valid (stored as empty); it must not hit NOT NULL.
	empty := enqueue(t, s, store.EnqueueParams{Queue: "empty", MaxAttempts: 1})
	if j := r(s.Get(ctx, empty)).must(t); len(j.Payload) != 0 {
		t.Fatalf("empty payload came back as %q", j.Payload)
	}
	if got := r(s.Lease(ctx, "b", 10, time.Minute)).must(t); len(got) != 0 {
		t.Fatalf("leased from the wrong queue: %+v", got)
	}
	if got := r(s.Lease(ctx, "a", 10, time.Minute)).must(t); len(got) != 1 {
		t.Fatalf("got %d", len(got))
	}
}
