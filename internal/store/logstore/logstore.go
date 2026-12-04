// Package logstore implements store.Store as an in-memory index backed by an
// append-only log on disk. Every mutation is written (and, with SyncAlways,
// fsynced) to the log before it is applied in memory. On open the log is
// replayed, a torn tail record is truncated, and the live state is compacted
// into a fresh segment.
//
// With an empty Dir the store is memory-only (no durability), which is useful
// for unit tests of code that needs a Store.
package logstore

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/hex"
	mrand "math/rand/v2"
	"sort"
	"sync"
	"time"

	"github.com/monishchaparla/go-task-queue/internal/store"
)

// SyncPolicy says when the log is fsynced.
type SyncPolicy int

const (
	// SyncAlways fsyncs every mutation before it is acknowledged.
	SyncAlways SyncPolicy = iota
	// SyncNone leaves flushing to the OS: a machine crash can lose recent
	// acknowledged writes, a process crash cannot.
	SyncNone
)

// Options configures a Store.
type Options struct {
	Dir          string // empty: memory only
	Sync         SyncPolicy
	SegmentBytes int64 // compact when the active segment grows past this; default 64 MiB
}

type job struct {
	store.Job
	BackoffBaseMs int64
	BackoffCapMs  int64
}

// Store is a log-backed store.Store.
type Store struct {
	mu     sync.Mutex
	jobs   map[int64]*job
	idem   map[string]int64 // queue + "\x00" + key -> id
	ready  map[string]*readyHeap
	leased map[int64]struct{}
	nextID int64
	log    *wal
	now    func() time.Time
}

var _ store.Store = (*Store)(nil)

// Open replays the log in opts.Dir (if any) and returns a ready store.
func Open(opts Options) (*Store, error) {
	s := &Store{
		jobs:   map[int64]*job{},
		idem:   map[string]int64{},
		ready:  map[string]*readyHeap{},
		leased: map[int64]struct{}{},
		nextID: 1,
		now:    time.Now,
	}
	if opts.Dir == "" {
		return s, nil
	}
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = 64 << 20
	}
	w, err := openWAL(opts.Dir, opts.Sync, opts.SegmentBytes, s.apply)
	if err != nil {
		return nil, err
	}
	s.log = w
	if err := s.log.compact(s.snapshot()); err != nil {
		_ = w.close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log == nil {
		return nil
	}
	err := s.log.close()
	s.log = nil
	return err
}

// apply installs a record in memory. Used both for replay and after a
// successful log write.
func (s *Store) apply(r record) {
	if r.Op == opSeq {
		s.nextID = max(s.nextID, r.ID)
		return
	}
	if r.Op == opDel {
		if j, ok := s.jobs[r.ID]; ok {
			if j.IdempotencyKey != "" {
				delete(s.idem, j.Queue+"\x00"+j.IdempotencyKey)
			}
			delete(s.leased, r.ID)
			delete(s.jobs, r.ID)
		}
		return
	}
	j := r.Job
	s.jobs[j.ID] = j
	if j.ID >= s.nextID {
		s.nextID = j.ID + 1
	}
	if j.IdempotencyKey != "" {
		s.idem[j.Queue+"\x00"+j.IdempotencyKey] = j.ID
	}
	if j.State == store.StateLeased {
		s.leased[j.ID] = struct{}{}
	} else {
		delete(s.leased, j.ID)
	}
	if j.State == store.StateReady {
		h := s.ready[j.Queue]
		if h == nil {
			h = &readyHeap{}
			s.ready[j.Queue] = h
		}
		heap.Push(h, readyEntry{runAt: j.RunAt, id: j.ID})
	}
}

func (s *Store) snapshot() []record {
	recs := make([]record, 0, len(s.jobs)+1)
	// Purged jobs vanish from the snapshot, so the id counter is saved explicitly.
	recs = append(recs, record{Op: opSeq, ID: s.nextID})
	for _, j := range s.jobs {
		recs = append(recs, record{Op: opPut, Job: j})
	}
	sort.Slice(recs[1:], func(a, b int) bool { return recs[a+1].Job.ID < recs[b+1].Job.ID })
	return recs
}

// commit makes recs durable (per the sync policy) and then applies them.
// Callers hold s.mu.
func (s *Store) commit(recs ...record) error {
	if s.log != nil {
		if err := s.log.append(recs); err != nil {
			return err
		}
	}
	for _, r := range recs {
		s.apply(r)
	}
	if s.log != nil && s.log.needsCompaction() {
		// The records are already durable; a failed compaction leaves the
		// old segments in place, so it is reported but loses nothing.
		return s.log.compact(s.snapshot())
	}
	return nil
}

func newToken() string {
	var b [16]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never returns an error on supported platforms
	return hex.EncodeToString(b[:])
}

func clone(j *job) *job { c := *j; return &c }

func (s *Store) Enqueue(ctx context.Context, p store.EnqueueParams) (int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.IdempotencyKey != "" {
		if id, ok := s.idem[p.Queue+"\x00"+p.IdempotencyKey]; ok {
			return id, false, nil
		}
	}
	now := s.now()
	runAt := p.RunAt
	if runAt.IsZero() {
		runAt = now.Add(p.Delay)
	}
	j := &job{
		Job: store.Job{
			ID: s.nextID, Queue: p.Queue, Payload: append([]byte(nil), p.Payload...), State: store.StateReady,
			MaxAttempts: p.MaxAttempts, IdempotencyKey: p.IdempotencyKey, RunAt: runAt, CreatedAt: now,
		},
		BackoffBaseMs: p.BackoffBase.Milliseconds(),
		BackoffCapMs:  p.BackoffCap.Milliseconds(),
	}
	if err := s.commit(record{Op: opPut, Job: j}); err != nil {
		return 0, false, err
	}
	return j.ID, true, nil
}

func (s *Store) Lease(ctx context.Context, queue string, n int, visibility time.Duration) ([]store.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	h := s.ready[queue]
	if h == nil {
		return nil, nil
	}
	now := s.now()
	var recs []record
	var popped []readyEntry
	for len(recs) < n && h.Len() > 0 {
		top := (*h)[0]
		if top.runAt.After(now) {
			break
		}
		heap.Pop(h)
		j, ok := s.jobs[top.id]
		// Lazy deletion: skip entries whose job moved on since it was pushed.
		if !ok || j.State != store.StateReady || !j.RunAt.Equal(top.runAt) || j.Attempts >= j.MaxAttempts {
			continue
		}
		popped = append(popped, top)
		c := clone(j)
		c.State = store.StateLeased
		c.Attempts++
		c.LeaseToken = newToken()
		c.LeaseExpiresAt = now.Add(visibility)
		recs = append(recs, record{Op: opPut, Job: c})
	}
	if len(recs) == 0 {
		return nil, nil
	}
	if err := s.commit(recs...); err != nil {
		// Nothing was applied; put the popped entries back so the jobs stay leaseable.
		for _, e := range popped {
			heap.Push(h, e)
		}
		return nil, err
	}
	out := make([]store.Job, len(recs))
	for i, r := range recs {
		out[i] = r.Job.Job
		out[i].LeasedAt = now
	}
	return out, nil
}

// leasedJob returns the job if token is its current lease token. Callers hold s.mu.
func (s *Store) leasedJob(id int64, token string) (*job, error) {
	j, ok := s.jobs[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	if j.State != store.StateLeased || j.LeaseToken != token {
		return nil, store.ErrStaleLease
	}
	return j, nil
}

func (s *Store) Ack(ctx context.Context, id int64, token string) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.leasedJob(id, token)
	if err != nil {
		return 0, err
	}
	now := s.now()
	c := clone(j)
	c.State = store.StateDone
	c.FinishedAt = now
	if err := s.commit(record{Op: opPut, Job: c}); err != nil {
		return 0, err
	}
	return now.Sub(c.CreatedAt), nil
}

// retry moves a job that finished an attempt to ready with backoff or to dead.
func retry(j *job, now time.Time, reason string) (*job, store.NackResult) {
	c := clone(j)
	c.LastError = reason
	c.LeaseExpiresAt = time.Time{}
	if c.Attempts >= c.MaxAttempts {
		c.State = store.StateDead
		c.FinishedAt = now
		return c, store.NackResult{State: store.StateDead}
	}
	maxD := store.MaxBackoff(time.Duration(c.BackoffBaseMs)*time.Millisecond, time.Duration(c.BackoffCapMs)*time.Millisecond, c.Attempts)
	var d time.Duration
	if maxD > 0 {
		d = time.Duration(mrand.Int64N(int64(maxD))) // full jitter: uniform in [0, maxD)
	}
	c.State = store.StateReady
	c.RunAt = now.Add(d)
	return c, store.NackResult{State: store.StateReady, RetryIn: d}
}

func (s *Store) Nack(ctx context.Context, id int64, token, reason string) (store.NackResult, error) {
	if err := ctx.Err(); err != nil {
		return store.NackResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.leasedJob(id, token)
	if err != nil {
		return store.NackResult{}, err
	}
	c, res := retry(j, s.now(), reason)
	if err := s.commit(record{Op: opPut, Job: c}); err != nil {
		return store.NackResult{}, err
	}
	return res, nil
}

func (s *Store) Heartbeat(ctx context.Context, id int64, token string, extend time.Duration) (time.Time, error) {
	if err := ctx.Err(); err != nil {
		return time.Time{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, err := s.leasedJob(id, token)
	if err != nil {
		return time.Time{}, err
	}
	c := clone(j)
	c.LeaseExpiresAt = s.now().Add(extend)
	if err := s.commit(record{Op: opPut, Job: c}); err != nil {
		return time.Time{}, err
	}
	return c.LeaseExpiresAt, nil
}

func (s *Store) Reap(ctx context.Context, limit int) (store.ReapResult, error) {
	if err := ctx.Err(); err != nil {
		return store.ReapResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var recs []record
	var res store.ReapResult
	for id := range s.leased {
		if len(recs) >= limit {
			break
		}
		j := s.jobs[id]
		if !j.LeaseExpiresAt.Before(now) {
			continue
		}
		c, r := retry(j, now, "lease expired")
		if r.State == store.StateDead {
			res.Dead++
		} else {
			res.Requeued++
		}
		recs = append(recs, record{Op: opPut, Job: c})
	}
	if len(recs) == 0 {
		return res, nil
	}
	if err := s.commit(recs...); err != nil {
		return store.ReapResult{}, err
	}
	return res, nil
}

func (s *Store) Stats(ctx context.Context) ([]store.QueueStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	byQ := map[string]*store.QueueStats{}
	for _, j := range s.jobs {
		q := byQ[j.Queue]
		if q == nil {
			q = &store.QueueStats{Queue: j.Queue}
			byQ[j.Queue] = q
		}
		switch j.State {
		case store.StateReady:
			if j.RunAt.After(now) {
				q.Scheduled++
			} else {
				q.Ready++
				q.OldestReadyAge = max(q.OldestReadyAge, now.Sub(j.RunAt))
			}
		case store.StateLeased:
			q.Leased++
		case store.StateDone:
			q.Done++
		case store.StateDead:
			q.Dead++
		}
	}
	out := make([]store.QueueStats, 0, len(byQ))
	for _, q := range byQ {
		out = append(out, *q)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Queue < out[b].Queue })
	return out, nil
}

func (s *Store) Get(ctx context.Context, id int64) (store.Job, error) {
	if err := ctx.Err(); err != nil {
		return store.Job{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return store.Job{}, store.ErrNotFound
	}
	return j.Job, nil
}

func (s *Store) ListDead(ctx context.Context, queue string, limit int) ([]store.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.Job
	for _, j := range s.jobs {
		if j.State == store.StateDead && (queue == "" || j.Queue == queue) {
			out = append(out, j.Job)
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if !out[a].FinishedAt.Equal(out[b].FinishedAt) {
			return out[a].FinishedAt.After(out[b].FinishedAt)
		}
		return out[a].ID > out[b].ID
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) Replay(ctx context.Context, id int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return store.ErrNotFound
	}
	if j.State != store.StateDead {
		return store.ErrNotDead
	}
	c := clone(j)
	c.State = store.StateReady
	c.Attempts = 0
	c.RunAt = s.now()
	c.FinishedAt = time.Time{}
	return s.commit(record{Op: opPut, Job: c})
}

func (s *Store) Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := s.now().Add(-olderThan)
	var recs []record
	for id, j := range s.jobs {
		if len(recs) >= limit {
			break
		}
		if j.State == store.StateDone && j.FinishedAt.Before(cutoff) {
			recs = append(recs, record{Op: opDel, ID: id})
		}
	}
	if len(recs) == 0 {
		return 0, nil
	}
	if err := s.commit(recs...); err != nil {
		return 0, err
	}
	return len(recs), nil
}

type readyEntry struct {
	runAt time.Time
	id    int64
}

type readyHeap []readyEntry

func (h readyHeap) Len() int { return len(h) }
func (h readyHeap) Less(a, b int) bool {
	if !h[a].runAt.Equal(h[b].runAt) {
		return h[a].runAt.Before(h[b].runAt)
	}
	return h[a].id < h[b].id
}
func (h readyHeap) Swap(a, b int) { h[a], h[b] = h[b], h[a] }
func (h *readyHeap) Push(x any)   { *h = append(*h, x.(readyEntry)) }
func (h *readyHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
