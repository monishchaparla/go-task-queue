// Command worker-demo is an example worker built on pkg/worker. Its handler
// sleeps a random time and optionally fails. With -exec-log it appends one
// line per execution and per Ack attempt, which the chaos suite reads.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
	"github.com/monishchaparla/go-task-queue/pkg/worker"
)

func main() {
	addr := flag.String("addr", envOr("QUEUE_ADDR", "127.0.0.1:7070"), "queue server gRPC address")
	queue := flag.String("queue", "default", "queue to consume")
	conc := flag.Int("concurrency", 4, "handlers running at once")
	vis := flag.Duration("visibility", 10*time.Second, "lease visibility timeout")
	hb := flag.Duration("heartbeat", 0, "heartbeat interval (0 = visibility/3, negative = off)")
	work := flag.Duration("work", 20*time.Millisecond, "max simulated work per job (uniform 0..work)")
	failRate := flag.Float64("fail-rate", 0, "probability a handler returns an error")
	execLog := flag.String("exec-log", "", "append execution/ack lines to this file")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Error("dial", "err", err)
		os.Exit(1)
	}
	defer conn.Close()

	var mu sync.Mutex
	var f *os.File
	if *execLog != "" {
		if f, err = os.OpenFile(*execLog, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err != nil {
			log.Error("open exec log", "err", err)
			os.Exit(1)
		}
		defer f.Close()
	}
	// record writes one line synchronously: if this process is killed right
	// after, the line is already in the OS page cache and survives.
	record := func(format string, a ...any) {
		if f == nil {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(f, format+"\n", a...)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("worker started", "queue", *queue, "addr", *addr, "concurrency", *conc)
	err = worker.Run(ctx, worker.Config{
		Client: queuev1.NewQueueClient(conn), Queue: *queue, Concurrency: *conc,
		Visibility: *vis, Heartbeat: *hb, Logger: log,
		BeforeAck: func(j *worker.Job) { record("ack %d %s", j.ID, j.LeaseToken) },
	}, func(ctx context.Context, j *worker.Job) error {
		record("exec %d %d %s", j.ID, j.Attempt, j.LeaseToken)
		if *work > 0 {
			select {
			case <-time.After(time.Duration(rand.Int64N(int64(*work)))):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if rand.Float64() < *failRate {
			return fmt.Errorf("simulated failure on attempt %d", j.Attempt)
		}
		return nil
	})
	if err != nil {
		log.Error("worker", "err", err)
		os.Exit(1)
	}
	log.Info("worker stopped")
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
