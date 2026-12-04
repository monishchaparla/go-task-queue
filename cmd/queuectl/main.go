// Command queuectl is a small CLI for the queue server's gRPC API:
// enqueue jobs, inspect and replay the dead-letter queue, and wait for a
// queue to drain (used by the Compose end-to-end check in CI).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
)

const usage = `usage: queuectl [-addr host:port] <command> [flags]

commands:
  enqueue -queue Q [-n N] [-payload P] [-key K] [-delay D]
  dead    [-queue Q] [-limit N]
  replay  ID
  get     ID
  wait    -http URL -queue Q -done N [-timeout D]   wait until N jobs of Q are done
`

func main() {
	addr := flag.String("addr", envOr("QUEUE_ADDR", "127.0.0.1:7070"), "queue server gRPC address")
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	flag.Parse()
	if flag.NArg() < 1 {
		flag.Usage()
		os.Exit(2)
	}
	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	c := queuev1.NewQueueClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	args := flag.Args()[1:]
	switch flag.Arg(0) {
	case "enqueue":
		fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
		queue := fs.String("queue", "default", "queue")
		n := fs.Int("n", 1, "number of jobs")
		payload := fs.String("payload", "", "payload (\"%d\" is replaced by the job index)")
		key := fs.String("key", "", "idempotency key (with -n > 1, \"-<index>\" is appended)")
		delay := fs.Duration("delay", 0, "run after this delay")
		check(fs.Parse(args))
		created := 0
		for i := 0; i < *n; i++ {
			k := *key
			if k != "" && *n > 1 {
				k = fmt.Sprintf("%s-%d", k, i)
			}
			p := *payload
			if p == "" {
				p = strconv.Itoa(i)
			}
			r, err := c.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: *queue, Payload: []byte(p), IdempotencyKey: k, DelayMs: delay.Milliseconds()})
			check(err)
			if r.Created {
				created++
			}
			if *n == 1 {
				fmt.Printf("id=%d created=%v\n", r.Id, r.Created)
			}
		}
		if *n > 1 {
			fmt.Printf("enqueued %d jobs (%d new) to %s\n", *n, created, *queue)
		}
	case "dead":
		fs := flag.NewFlagSet("dead", flag.ExitOnError)
		queue := fs.String("queue", "", "queue (empty = all)")
		limit := fs.Int("limit", 20, "max jobs")
		check(fs.Parse(args))
		r, err := c.ListDead(ctx, &queuev1.ListDeadRequest{Queue: *queue, Limit: int32(*limit)})
		check(err)
		for _, j := range r.Jobs {
			fmt.Printf("%d\t%s\tattempts=%d/%d\t%s\n", j.Id, j.Queue, j.Attempts, j.MaxAttempts, j.LastError)
		}
	case "replay", "get":
		if len(args) != 1 {
			flag.Usage()
			os.Exit(2)
		}
		id, err := strconv.ParseInt(args[0], 10, 64)
		check(err)
		if flag.Arg(0) == "replay" {
			_, err = c.Replay(ctx, &queuev1.ReplayRequest{Id: id})
			check(err)
			fmt.Println("replayed", id)
			return
		}
		j, err := c.GetJob(ctx, &queuev1.GetJobRequest{Id: id})
		check(err)
		out, _ := json.MarshalIndent(map[string]any{"id": j.Id, "queue": j.Queue, "state": j.State,
			"attempts": j.Attempts, "max_attempts": j.MaxAttempts, "last_error": j.LastError}, "", "  ")
		fmt.Println(string(out))
	case "wait":
		fs := flag.NewFlagSet("wait", flag.ExitOnError)
		base := fs.String("http", "http://127.0.0.1:7071", "server HTTP base URL")
		queue := fs.String("queue", "default", "queue")
		want := fs.Int64("done", 1, "done count to wait for")
		timeout := fs.Duration("timeout", 2*time.Minute, "give up after")
		check(fs.Parse(args))
		deadline := time.Now().Add(*timeout)
		for {
			done, err := doneCount(*base, *queue)
			if err == nil && done >= *want {
				fmt.Printf("%s: %d done\n", *queue, done)
				return
			}
			if time.Now().After(deadline) {
				fmt.Fprintf(os.Stderr, "timeout: %s has %d done, want %d (last error: %v)\n", *queue, done, *want, err)
				os.Exit(1)
			}
			time.Sleep(500 * time.Millisecond)
		}
	default:
		flag.Usage()
		os.Exit(2)
	}
}

func doneCount(base, queue string) (int64, error) {
	resp, err := http.Get(base + "/v1/stats")
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var s struct {
		Queues []struct {
			Queue string `json:"queue"`
			Done  int64  `json:"done"`
		} `json:"queues"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return 0, err
	}
	for _, q := range s.Queues {
		if q.Queue == queue {
			return q.Done, nil
		}
	}
	return 0, nil
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
