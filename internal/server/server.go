// Package server exposes a store.Store over gRPC and HTTP and runs the
// background reaper and retention loops. It is stateless: every replica can
// serve every call, and the loops are safe to run on all replicas at once.
package server

import (
	"context"
	"errors"
	"log/slog"
	"regexp"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
	"github.com/monishchaparla/go-task-queue/internal/metrics"
	"github.com/monishchaparla/go-task-queue/internal/store"
)

// Limits enforced on every request (trust boundary).
const (
	MaxPayloadBytes = 1 << 20
	MaxKeyLen       = 256
	MaxErrorLen     = 4096
	MaxLeaseBatch   = 1000
	MinVisibility   = 10 * time.Millisecond
	MaxVisibility   = 12 * time.Hour
	DefaultVis      = 30 * time.Second
)

var queueName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// QueueConfig is the retry policy of one queue.
type QueueConfig struct {
	MaxAttempts int           `json:"max_attempts"`
	BackoffBase time.Duration `json:"backoff_base"`
	BackoffCap  time.Duration `json:"backoff_cap"`
}

// Config configures a Server. Zero values get defaults.
type Config struct {
	Default       QueueConfig
	Queues        map[string]QueueConfig
	ReapInterval  time.Duration // default 1s
	ReapBatch     int           // default 500
	Retention     time.Duration // done jobs older than this are deleted; default 24h
	PurgeInterval time.Duration // default 1m
	Logger        *slog.Logger
	Metrics       *metrics.Metrics
}

// Server implements queuev1.QueueServer.
type Server struct {
	queuev1.UnimplementedQueueServer
	store store.Store
	cfg   Config
	log   *slog.Logger
	m     *metrics.Metrics
}

// New returns a Server over s.
func New(s store.Store, cfg Config) *Server {
	if cfg.Default.MaxAttempts <= 0 {
		cfg.Default.MaxAttempts = 5
	}
	if cfg.Default.BackoffBase <= 0 {
		cfg.Default.BackoffBase = time.Second
	}
	if cfg.Default.BackoffCap <= 0 {
		cfg.Default.BackoffCap = 5 * time.Minute
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = time.Second
	}
	if cfg.ReapBatch <= 0 {
		cfg.ReapBatch = 500
	}
	if cfg.Retention <= 0 {
		cfg.Retention = 24 * time.Hour
	}
	if cfg.PurgeInterval <= 0 {
		cfg.PurgeInterval = time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Server{store: s, cfg: cfg, log: cfg.Logger, m: cfg.Metrics}
}

func (s *Server) queueConfig(q string) QueueConfig {
	c, ok := s.cfg.Queues[q]
	if !ok {
		return s.cfg.Default
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = s.cfg.Default.MaxAttempts
	}
	if c.BackoffBase <= 0 {
		c.BackoffBase = s.cfg.Default.BackoffBase
	}
	if c.BackoffCap <= 0 {
		c.BackoffCap = s.cfg.Default.BackoffCap
	}
	return c
}

// toStatus maps store errors to gRPC codes. Unknown errors (database down,
// timeouts) are Unavailable so clients know to retry.
func toStatus(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, store.ErrStaleLease), errors.Is(err, store.ErrNotDead):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Unavailable, "store unavailable")
	}
}

func invalid(msg string) error { return status.Error(codes.InvalidArgument, msg) }

func tokenPrefix(t string) string { return t[:min(8, len(t))] }

func ms(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func toProto(j store.Job) *queuev1.Job {
	return &queuev1.Job{
		Id: j.ID, Queue: j.Queue, Payload: j.Payload, State: j.State, Attempts: int32(j.Attempts),
		MaxAttempts: int32(j.MaxAttempts), LeaseToken: j.LeaseToken, LeaseExpiresAtMs: ms(j.LeaseExpiresAt),
		IdempotencyKey: j.IdempotencyKey, LastError: j.LastError, RunAtMs: ms(j.RunAt),
		CreatedAtMs: ms(j.CreatedAt), FinishedAtMs: ms(j.FinishedAt),
	}
}

func (s *Server) Enqueue(ctx context.Context, r *queuev1.EnqueueRequest) (*queuev1.EnqueueResponse, error) {
	if !queueName.MatchString(r.Queue) {
		return nil, invalid("queue must match [A-Za-z0-9._-]{1,128}")
	}
	if len(r.Payload) > MaxPayloadBytes {
		return nil, invalid("payload larger than 1 MiB")
	}
	if len(r.IdempotencyKey) > MaxKeyLen {
		return nil, invalid("idempotency_key longer than 256 bytes")
	}
	if r.DelayMs < 0 || r.RunAtMs < 0 {
		return nil, invalid("negative delay or run_at")
	}
	qc := s.queueConfig(r.Queue)
	p := store.EnqueueParams{
		Queue: r.Queue, Payload: r.Payload, IdempotencyKey: r.IdempotencyKey,
		Delay: time.Duration(r.DelayMs) * time.Millisecond, MaxAttempts: qc.MaxAttempts,
		BackoffBase: qc.BackoffBase, BackoffCap: qc.BackoffCap,
	}
	if r.RunAtMs > 0 {
		p.RunAt = time.UnixMilli(r.RunAtMs)
	}
	id, created, err := s.store.Enqueue(ctx, p)
	if err != nil {
		s.log.Error("enqueue failed", "queue", r.Queue, "err", err)
		return nil, toStatus(err)
	}
	if created {
		s.m.Add(metrics.Enqueued, 1)
	} else {
		s.m.Add(metrics.Deduped, 1)
	}
	return &queuev1.EnqueueResponse{Id: id, Created: created}, nil
}

func visibility(msVal int64) (time.Duration, error) {
	if msVal == 0 {
		return DefaultVis, nil
	}
	d := time.Duration(msVal) * time.Millisecond
	if d < MinVisibility || d > MaxVisibility {
		return 0, invalid("visibility/extend must be between 10ms and 12h")
	}
	return d, nil
}

func (s *Server) Lease(ctx context.Context, r *queuev1.LeaseRequest) (*queuev1.LeaseResponse, error) {
	if !queueName.MatchString(r.Queue) {
		return nil, invalid("queue must match [A-Za-z0-9._-]{1,128}")
	}
	n := int(r.MaxJobs)
	if n <= 0 {
		n = 1
	}
	if n > MaxLeaseBatch {
		return nil, invalid("max_jobs above 1000")
	}
	vis, err := visibility(r.VisibilityTimeoutMs)
	if err != nil {
		return nil, err
	}
	jobs, err := s.store.Lease(ctx, r.Queue, n, vis)
	if err != nil {
		s.log.Error("lease failed", "queue", r.Queue, "err", err)
		return nil, toStatus(err)
	}
	resp := &queuev1.LeaseResponse{Jobs: make([]*queuev1.Job, len(jobs))}
	for i, j := range jobs {
		resp.Jobs[i] = toProto(j)
		s.m.ObserveLease(j.Queue, j.LeasedAt.Sub(j.RunAt))
		s.log.Debug("leased", "job_id", j.ID, "queue", j.Queue, "attempt", j.Attempts, "lease", tokenPrefix(j.LeaseToken))
	}
	s.m.Add(metrics.Leased, len(jobs))
	return resp, nil
}

func (s *Server) leaseErr(err error, op string, id int64, token string) error {
	if errors.Is(err, store.ErrStaleLease) {
		s.m.Add(metrics.StaleLease, 1)
		s.log.Info("stale lease rejected", "op", op, "job_id", id, "lease", tokenPrefix(token))
	} else if !errors.Is(err, store.ErrNotFound) {
		s.log.Error(op+" failed", "job_id", id, "err", err)
	}
	return toStatus(err)
}

func (s *Server) Ack(ctx context.Context, r *queuev1.AckRequest) (*queuev1.AckResponse, error) {
	e2e, err := s.store.Ack(ctx, r.Id, r.LeaseToken)
	if err != nil {
		return nil, s.leaseErr(err, "ack", r.Id, r.LeaseToken)
	}
	s.m.Add(metrics.Acked, 1)
	s.m.ObserveAck(e2e)
	s.m.ObserveHandler(time.Duration(r.HandlerMs) * time.Millisecond)
	s.log.Debug("acked", "job_id", r.Id, "lease", tokenPrefix(r.LeaseToken))
	return &queuev1.AckResponse{}, nil
}

func (s *Server) Nack(ctx context.Context, r *queuev1.NackRequest) (*queuev1.NackResponse, error) {
	reason := r.Error
	if len(reason) > MaxErrorLen {
		reason = reason[:MaxErrorLen]
	}
	res, err := s.store.Nack(ctx, r.Id, r.LeaseToken, reason)
	if err != nil {
		return nil, s.leaseErr(err, "nack", r.Id, r.LeaseToken)
	}
	s.m.Add(metrics.Nacked, 1)
	s.m.ObserveHandler(time.Duration(r.HandlerMs) * time.Millisecond)
	if res.State == store.StateDead {
		s.m.Add(metrics.DeadLettered, 1)
		s.log.Warn("job dead-lettered", "job_id", r.Id, "lease", tokenPrefix(r.LeaseToken), "last_error", reason)
	} else {
		s.m.Add(metrics.Retried, 1)
		s.log.Info("job retry scheduled", "job_id", r.Id, "lease", tokenPrefix(r.LeaseToken), "retry_in", res.RetryIn.String())
	}
	return &queuev1.NackResponse{State: res.State, RetryInMs: res.RetryIn.Milliseconds()}, nil
}

func (s *Server) Heartbeat(ctx context.Context, r *queuev1.HeartbeatRequest) (*queuev1.HeartbeatResponse, error) {
	ext, err := visibility(r.ExtendMs)
	if err != nil {
		return nil, err
	}
	exp, err := s.store.Heartbeat(ctx, r.Id, r.LeaseToken, ext)
	if err != nil {
		return nil, s.leaseErr(err, "heartbeat", r.Id, r.LeaseToken)
	}
	return &queuev1.HeartbeatResponse{LeaseExpiresAtMs: exp.UnixMilli()}, nil
}

func (s *Server) GetJob(ctx context.Context, r *queuev1.GetJobRequest) (*queuev1.Job, error) {
	j, err := s.store.Get(ctx, r.Id)
	if err != nil {
		return nil, toStatus(err)
	}
	return toProto(j), nil
}

func deadLimit(l int) int {
	if l <= 0 || l > 1000 {
		return 100
	}
	return l
}

func (s *Server) ListDead(ctx context.Context, r *queuev1.ListDeadRequest) (*queuev1.ListDeadResponse, error) {
	if r.Queue != "" && !queueName.MatchString(r.Queue) {
		return nil, invalid("queue must match [A-Za-z0-9._-]{1,128}")
	}
	jobs, err := s.store.ListDead(ctx, r.Queue, deadLimit(int(r.Limit)))
	if err != nil {
		return nil, toStatus(err)
	}
	resp := &queuev1.ListDeadResponse{}
	for _, j := range jobs {
		resp.Jobs = append(resp.Jobs, toProto(j))
	}
	return resp, nil
}

func (s *Server) Replay(ctx context.Context, r *queuev1.ReplayRequest) (*queuev1.ReplayResponse, error) {
	if err := s.store.Replay(ctx, r.Id); err != nil {
		return nil, toStatus(err)
	}
	s.m.Add(metrics.Replayed, 1)
	s.log.Info("dead job replayed", "job_id", r.Id)
	return &queuev1.ReplayResponse{}, nil
}

// UnaryInterceptor records RPC latency by method and code.
func (s *Server) UnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := h(ctx, req)
	s.m.ObserveRPC(info.FullMethod, status.Code(err).String(), time.Since(start))
	return resp, err
}

// ReapOnce runs one reaper pass over all expired leases, in batches.
func (s *Server) ReapOnce(ctx context.Context) (store.ReapResult, error) {
	var total store.ReapResult
	for {
		r, err := s.store.Reap(ctx, s.cfg.ReapBatch)
		total.Requeued += r.Requeued
		total.Dead += r.Dead
		s.m.Add(metrics.LeaseExpired, r.Requeued+r.Dead)
		s.m.Add(metrics.Retried, r.Requeued)
		s.m.Add(metrics.DeadLettered, r.Dead)
		if err != nil || r.Requeued+r.Dead < s.cfg.ReapBatch {
			if total.Requeued+total.Dead > 0 {
				s.log.Info("reaped expired leases", "requeued", total.Requeued, "dead", total.Dead)
			}
			return total, err
		}
	}
}

// PurgeOnce deletes done jobs older than the retention window.
func (s *Server) PurgeOnce(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := s.store.Purge(ctx, s.cfg.Retention, 1000)
		total += n
		s.m.Add(metrics.Purged, n)
		if err != nil || n < 1000 {
			return total, err
		}
	}
}

// RunLoops runs the reaper and retention loops until ctx is cancelled.
func (s *Server) RunLoops(ctx context.Context) {
	reap := time.NewTicker(s.cfg.ReapInterval)
	purge := time.NewTicker(s.cfg.PurgeInterval)
	defer reap.Stop()
	defer purge.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-reap.C:
			if _, err := s.ReapOnce(ctx); err != nil && ctx.Err() == nil {
				s.log.Error("reap failed", "err", err)
			}
		case <-purge.C:
			if _, err := s.PurgeOnce(ctx); err != nil && ctx.Err() == nil {
				s.log.Error("purge failed", "err", err)
			}
		}
	}
}
