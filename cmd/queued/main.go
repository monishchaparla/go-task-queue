// Command queued is the queue server: gRPC API, HTTP API, /metrics,
// dashboard, reaper and retention loops.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
	"github.com/monishchaparla/go-task-queue/internal/metrics"
	"github.com/monishchaparla/go-task-queue/internal/server"
	"github.com/monishchaparla/go-task-queue/internal/store"
	"github.com/monishchaparla/go-task-queue/internal/store/open"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// parseQueues reads {"emails": {"max_attempts": 8, "backoff_base": "2s", "backoff_cap": "10m"}}.
func parseQueues(s string) (map[string]server.QueueConfig, error) {
	if s == "" {
		return nil, nil
	}
	var raw map[string]struct {
		MaxAttempts int    `json:"max_attempts"`
		BackoffBase string `json:"backoff_base"`
		BackoffCap  string `json:"backoff_cap"`
	}
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, err
	}
	out := map[string]server.QueueConfig{}
	for q, c := range raw {
		qc := server.QueueConfig{MaxAttempts: c.MaxAttempts}
		var err error
		if c.BackoffBase != "" {
			if qc.BackoffBase, err = time.ParseDuration(c.BackoffBase); err != nil {
				return nil, fmt.Errorf("queue %s: %w", q, err)
			}
		}
		if c.BackoffCap != "" {
			if qc.BackoffCap, err = time.ParseDuration(c.BackoffCap); err != nil {
				return nil, fmt.Errorf("queue %s: %w", q, err)
			}
		}
		out[q] = qc
	}
	return out, nil
}

func main() {
	var (
		grpcAddr     = flag.String("grpc-addr", env("QUEUE_GRPC_ADDR", "127.0.0.1:7070"), "gRPC listen address")
		httpAddr     = flag.String("http-addr", env("QUEUE_HTTP_ADDR", "127.0.0.1:7071"), "HTTP listen address (API, /metrics, /dashboard)")
		dsn          = flag.String("store", env("QUEUE_STORE", "memory"), "postgres://..., log:DIR or memory (env QUEUE_STORE)")
		syncPolicy   = flag.String("sync", env("QUEUE_SYNC", "always"), "log store fsync policy: always or none")
		maxAttempts  = flag.Int("max-attempts", 5, "default max attempts per job")
		backoffBase  = flag.Duration("backoff-base", time.Second, "default retry backoff base")
		backoffCap   = flag.Duration("backoff-cap", 5*time.Minute, "default retry backoff cap")
		queues       = flag.String("queues", env("QUEUE_QUEUES", ""), `per-queue overrides as JSON, e.g. {"emails":{"max_attempts":8,"backoff_base":"2s"}}`)
		reapInterval = flag.Duration("reap-interval", time.Second, "how often to requeue expired leases")
		retention    = flag.Duration("retention", 24*time.Hour, "delete done jobs older than this")
		purgeEvery   = flag.Duration("purge-interval", time.Minute, "how often to run retention")
		drain        = flag.Duration("shutdown-timeout", 15*time.Second, "max time to drain in-flight RPCs on shutdown")
		logLevel     = flag.String("log-level", env("QUEUE_LOG_LEVEL", "info"), "debug, info, warn or error")
	)
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		fmt.Fprintln(os.Stderr, "bad -log-level:", err)
		os.Exit(2)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	qcfg, err := parseQueues(*queues)
	if err != nil {
		log.Error("bad -queues", "err", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := openWithRetry(ctx, *dsn, *syncPolicy, log)
	if err != nil {
		log.Error("open store", "err", err)
		os.Exit(1)
	}
	defer st.Close()

	m := metrics.New(st, log)
	srv := server.New(st, server.Config{
		Default:      server.QueueConfig{MaxAttempts: *maxAttempts, BackoffBase: *backoffBase, BackoffCap: *backoffCap},
		Queues:       qcfg,
		ReapInterval: *reapInterval, Retention: *retention, PurgeInterval: *purgeEvery,
		Logger: log, Metrics: m,
	})

	gl, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Error("listen grpc", "err", err)
		os.Exit(1)
	}
	gs := grpc.NewServer(grpc.UnaryInterceptor(srv.UnaryInterceptor), grpc.MaxRecvMsgSize(2*server.MaxPayloadBytes))
	queuev1.RegisterQueueServer(gs, srv)
	hs := &http.Server{Addr: *httpAddr, Handler: srv.HTTPHandler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second}

	loopCtx, stopLoops := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); srv.RunLoops(loopCtx) }()
	go func() {
		defer wg.Done()
		if err := gs.Serve(gl); err != nil {
			log.Error("grpc serve", "err", err)
			stop()
		}
	}()
	go func() {
		defer wg.Done()
		if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http serve", "err", err)
			stop()
		}
	}()
	log.Info("queued started", "grpc", gl.Addr().String(), "http", *httpAddr)

	<-ctx.Done()
	log.Info("shutting down: draining in-flight RPCs", "timeout", drain.String())
	stopLoops()
	shCtx, cancel := context.WithTimeout(context.Background(), *drain)
	defer cancel()
	done := make(chan struct{})
	go func() { gs.GracefulStop(); close(done) }()
	_ = hs.Shutdown(shCtx)
	select {
	case <-done:
	case <-shCtx.Done():
		log.Warn("drain timeout; closing remaining RPCs")
		gs.Stop()
	}
	wg.Wait()
	log.Info("stopped")
}

// openWithRetry waits up to a minute for the store (Postgres may still be
// starting under Compose).
func openWithRetry(ctx context.Context, dsn, sync string, log *slog.Logger) (store.Store, error) {
	deadline := time.Now().Add(time.Minute)
	for {
		st, err := open.Store(ctx, dsn, sync)
		if err == nil || time.Now().After(deadline) || ctx.Err() != nil {
			return st, err
		}
		log.Warn("store not ready; retrying", "err", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
