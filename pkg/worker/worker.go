// Package worker is the Go worker SDK: it leases jobs from a queue server,
// runs a handler with bounded concurrency, heartbeats while the handler runs,
// and acks or nacks the result. Delivery is at-least-once, so handlers must
// be idempotent; Job.ID is stable across retries and can be used to dedupe.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
)

// Job is what a handler receives.
type Job struct {
	ID             int64
	Queue          string
	Payload        []byte
	Attempt        int
	MaxAttempts    int
	IdempotencyKey string
	LeaseToken     string
}

// Handler processes one job. Returning nil acks it; an error nacks it (the
// server retries with backoff or dead-letters it). ctx is cancelled if the
// lease is lost, because the result would be rejected anyway.
type Handler func(ctx context.Context, j *Job) error

// Config configures Run.
type Config struct {
	Client      queuev1.QueueClient
	Queue       string
	Concurrency int           // default 1
	Visibility  time.Duration // lease length; default 30s
	// Heartbeat interval while a handler runs. Default Visibility/3.
	// Negative disables heartbeats (tests use this to simulate a stalled worker).
	Heartbeat  time.Duration
	PollMin    time.Duration // idle poll backoff start; default 50ms
	PollMax    time.Duration // idle poll backoff cap; default 2s
	RPCTimeout time.Duration // per RPC; default 5s
	Logger     *slog.Logger
	// BeforeAck, if set, runs just before Ack is sent (the chaos suite logs
	// the lease token here to check invariant 3).
	BeforeAck func(j *Job)
}

func (c *Config) defaults() error {
	if c.Client == nil || c.Queue == "" {
		return errors.New("worker: Client and Queue are required")
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.Visibility <= 0 {
		c.Visibility = 30 * time.Second
	}
	if c.Heartbeat == 0 {
		c.Heartbeat = c.Visibility / 3
	}
	if c.PollMin <= 0 {
		c.PollMin = 50 * time.Millisecond
	}
	if c.PollMax <= 0 {
		c.PollMax = 2 * time.Second
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 5 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

// Run processes jobs until ctx is cancelled, then stops leasing and waits for
// in-flight handlers to finish and report (graceful shutdown). Handlers are
// not cancelled by ctx; they are cancelled only if their lease is lost.
func Run(ctx context.Context, cfg Config, h Handler) error {
	if err := cfg.defaults(); err != nil {
		return err
	}
	slots := make(chan struct{}, cfg.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()
	idle := cfg.PollMin
	for {
		// Wait for one free slot, then take any others that are free.
		select {
		case <-ctx.Done():
			return nil
		case slots <- struct{}{}:
		}
		free := 1
	fill:
		for free < cfg.Concurrency {
			select {
			case slots <- struct{}{}:
				free++
			default:
				break fill
			}
		}
		rctx, cancel := context.WithTimeout(ctx, cfg.RPCTimeout)
		resp, err := cfg.Client.Lease(rctx, &queuev1.LeaseRequest{
			Queue: cfg.Queue, MaxJobs: int32(free), VisibilityTimeoutMs: cfg.Visibility.Milliseconds(),
		})
		cancel()
		var jobs []*queuev1.Job
		if err != nil {
			if ctx.Err() == nil {
				cfg.Logger.Warn("lease failed", "queue", cfg.Queue, "err", err)
			}
		} else {
			jobs = resp.Jobs
		}
		for i := len(jobs); i < free; i++ {
			<-slots
		}
		if len(jobs) == 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(idle):
			}
			idle = min(idle*2, cfg.PollMax)
			continue
		}
		idle = cfg.PollMin
		for _, pj := range jobs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				process(cfg, h, pj)
			}()
		}
	}
}

func process(cfg Config, h Handler, pj *queuev1.Job) {
	j := &Job{ID: pj.Id, Queue: pj.Queue, Payload: pj.Payload, Attempt: int(pj.Attempts),
		MaxAttempts: int(pj.MaxAttempts), IdempotencyKey: pj.IdempotencyKey, LeaseToken: pj.LeaseToken}
	log := cfg.Logger.With("job_id", j.ID, "queue", j.Queue, "attempt", j.Attempt, "lease", j.LeaseToken[:min(8, len(j.LeaseToken))])
	hctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lost := make(chan struct{})
	stopHB := make(chan struct{})
	var hbDone sync.WaitGroup
	if cfg.Heartbeat > 0 {
		hbDone.Add(1)
		go func() {
			defer hbDone.Done()
			t := time.NewTicker(cfg.Heartbeat)
			defer t.Stop()
			for {
				select {
				case <-stopHB:
					return
				case <-t.C:
					rctx, rcancel := context.WithTimeout(context.Background(), cfg.RPCTimeout)
					_, err := cfg.Client.Heartbeat(rctx, &queuev1.HeartbeatRequest{Id: j.ID, LeaseToken: j.LeaseToken, ExtendMs: cfg.Visibility.Milliseconds()})
					rcancel()
					if c := status.Code(err); c == codes.FailedPrecondition || c == codes.NotFound {
						log.Warn("lease lost; cancelling handler", "err", err)
						close(lost)
						cancel()
						return
					}
					if err != nil {
						log.Warn("heartbeat failed", "err", err)
					}
				}
			}
		}()
	}
	start := time.Now()
	herr := safeCall(hctx, h, j)
	elapsed := time.Since(start)
	close(stopHB)
	hbDone.Wait()
	select {
	case <-lost:
		return // the server already rejected this lease; reporting would fail
	default:
	}
	rctx, rcancel := context.WithTimeout(context.Background(), cfg.RPCTimeout)
	defer rcancel()
	if herr == nil {
		if cfg.BeforeAck != nil {
			cfg.BeforeAck(j)
		}
		_, err := cfg.Client.Ack(rctx, &queuev1.AckRequest{Id: j.ID, LeaseToken: j.LeaseToken, HandlerMs: elapsed.Milliseconds()})
		switch {
		case err == nil:
			log.Debug("acked", "handler_ms", elapsed.Milliseconds())
		case status.Code(err) == codes.FailedPrecondition:
			log.Warn("ack rejected: lease expired and job was taken back (it will run again)")
		default:
			log.Warn("ack failed; job will be redelivered after its lease expires", "err", err)
		}
		return
	}
	resp, err := cfg.Client.Nack(rctx, &queuev1.NackRequest{Id: j.ID, LeaseToken: j.LeaseToken, Error: herr.Error(), HandlerMs: elapsed.Milliseconds()})
	if err != nil {
		log.Warn("nack failed; job will be redelivered after its lease expires", "err", err, "handler_err", herr)
		return
	}
	log.Info("nacked", "handler_err", herr, "next_state", resp.State, "retry_in_ms", resp.RetryInMs)
}

// safeCall turns a handler panic into an error so one bad job cannot kill the worker.
func safeCall(ctx context.Context, h Handler, j *Job) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return h(ctx, j)
}
