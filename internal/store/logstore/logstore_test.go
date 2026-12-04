package logstore

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/monishchaparla/go-task-queue/internal/store"
	"github.com/monishchaparla/go-task-queue/internal/store/storetest"
)

func TestConformanceMemory(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		s, err := Open(Options{})
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
}

func TestConformanceDisk(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		s, err := Open(Options{Dir: t.TempDir(), Sync: SyncNone})
		if err != nil {
			t.Fatal(err)
		}
		return s
	})
}

// Every acknowledged mutation survives a reopen, including lease tokens.
func TestRecoveryAfterReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	p := store.EnqueueParams{Queue: "q", Payload: []byte("p"), MaxAttempts: 3, IdempotencyKey: "k"}
	done, _, _ := s.Enqueue(ctx, p)
	p.IdempotencyKey = ""
	leased, _, _ := s.Enqueue(ctx, p)
	ready, _, _ := s.Enqueue(ctx, p)
	jobs, err := s.Lease(ctx, "q", 2, time.Hour)
	if err != nil || len(jobs) != 2 {
		t.Fatal(jobs, err)
	}
	if _, err := s.Ack(ctx, done, jobs[0].LeaseToken); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash: drop the file handle without Close's final sync.
	// Writes are unbuffered, so this is what a killed process leaves behind.
	s.log.f.Close()
	s.log.f = nil
	s2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if j, _ := s2.Get(ctx, done); j.State != store.StateDone {
		t.Fatalf("done job after reopen: %+v", j)
	}
	if _, err := s2.Ack(ctx, leased, jobs[1].LeaseToken); err != nil {
		t.Fatalf("lease token lost across reopen: %v", err)
	}
	got, err := s2.Lease(ctx, "q", 10, time.Hour)
	if err != nil || len(got) != 1 || got[0].ID != ready {
		t.Fatalf("ready job after reopen: %+v %v", got, err)
	}
	if id, created, _ := s2.Enqueue(ctx, store.EnqueueParams{Queue: "q", IdempotencyKey: "k", MaxAttempts: 1}); created || id != done {
		t.Fatalf("idempotency index lost: id=%d created=%v", id, created)
	}
	if id, _, _ := s2.Enqueue(ctx, p); id <= ready {
		t.Fatalf("id %d reused after reopen", id)
	}
}

// A torn tail record (crash mid-write) is truncated; everything before it survives.
func TestTornTailIsTruncated(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	id, _, _ := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 1})
	s.Close()
	segs, _ := listSegments(dir)
	path := filepath.Join(dir, segName(segs[len(segs)-1]))
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{200, 0, 0, 0, 1, 2, 3, 4, '{', '"'}) // header promising 200 bytes, then a crash
	f.Close()
	s2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open after torn write: %v", err)
	}
	defer s2.Close()
	if j, err := s2.Get(ctx, id); err != nil || j.Queue != "q" {
		t.Fatalf("job before the torn record lost: %+v %v", j, err)
	}
}

// A checksum mismatch in a sealed (non-last) segment is corruption, not a torn write.
func TestCorruptSealedSegmentFails(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, _ := Open(Options{Dir: dir})
	s.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 1})
	s.Close()
	segs, _ := listSegments(dir)
	path := filepath.Join(dir, segName(segs[0]))
	b, _ := os.ReadFile(path)
	b[len(b)-2] ^= 0xff
	os.WriteFile(path, b, 0o644)
	// A newer segment makes the damaged one sealed.
	os.WriteFile(filepath.Join(dir, segName(segs[0]+1)), nil, 0o644)
	if _, err := Open(Options{Dir: dir}); err == nil {
		t.Fatal("open succeeded on a corrupt sealed segment")
	}
}

// Compaction keeps the log bounded and the state intact.
func TestCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir, Sync: SyncNone, SegmentBytes: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	var last int64
	for i := 0; i < 500; i++ {
		last, _, _ = s.Enqueue(ctx, store.EnqueueParams{Queue: "q", Payload: []byte("payload"), MaxAttempts: 1})
		jobs, _ := s.Lease(ctx, "q", 1, time.Hour)
		s.Ack(ctx, jobs[0].ID, jobs[0].LeaseToken)
		s.Purge(ctx, 0, 10)
	}
	keep, _, _ := s.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 1})
	s.Close()
	segs, _ := listSegments(dir)
	if len(segs) != 1 {
		t.Fatalf("%d segments after compaction, want 1", len(segs))
	}
	fi, _ := os.Stat(filepath.Join(dir, segName(segs[0])))
	if fi.Size() > 8<<10 {
		t.Fatalf("segment is %d bytes; compaction did not bound it", fi.Size())
	}
	s2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if _, err := s2.Get(ctx, keep); err != nil {
		t.Fatal(err)
	}
	if id, _, _ := s2.Enqueue(ctx, store.EnqueueParams{Queue: "q", MaxAttempts: 1}); id <= keep || id <= last {
		t.Fatalf("id %d reused", id)
	}
}
