package server_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
	"github.com/monishchaparla/go-task-queue/internal/metrics"
	"github.com/monishchaparla/go-task-queue/internal/server"
	"github.com/monishchaparla/go-task-queue/internal/store"
	"github.com/monishchaparla/go-task-queue/internal/store/teststores"
	"github.com/monishchaparla/go-task-queue/pkg/worker"
)

type harness struct {
	client queuev1.QueueClient
	m      *metrics.Metrics
	gs     *grpc.Server
	http   *httptest.Server
	store  store.Store
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// start serves st over an in-memory gRPC connection and an httptest server,
// with the reaper loop running every 20ms.
func start(t *testing.T, st store.Store, cfg server.Config) *harness {
	t.Helper()
	m := metrics.New(st, quiet)
	cfg.Logger, cfg.Metrics = quiet, m
	if cfg.ReapInterval == 0 {
		cfg.ReapInterval = 20 * time.Millisecond
	}
	srv := server.New(st, cfg)
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.UnaryInterceptor(srv.UnaryInterceptor), grpc.MaxRecvMsgSize(2*server.MaxPayloadBytes))
	queuev1.RegisterQueueServer(gs, srv)
	go gs.Serve(lis)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go srv.RunLoops(ctx)
	hs := httptest.NewServer(srv.HTTPHandler())
	t.Cleanup(func() {
		cancel()
		hs.Close()
		conn.Close()
		gs.Stop()
		st.Close()
	})
	return &harness{client: queuev1.NewQueueClient(conn), m: m, gs: gs, http: hs, store: st}
}

// forEachStore runs fn against the memory store and (when TEST_DATABASE_URL is set) Postgres.
func forEachStore(t *testing.T, fn func(t *testing.T, st store.Store)) {
	for name, f := range teststores.All {
		t.Run(name, func(t *testing.T) { fn(t, f(t)) })
	}
}

// execLog counts handler executions per job id.
type execLog struct {
	mu sync.Mutex
	n  map[int64]int
}

func (e *execLog) add(id int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.n == nil {
		e.n = map[int64]int{}
	}
	e.n[id]++
}

func (e *execLog) get(id int64) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.n[id]
}

func runWorker(t *testing.T, cfg worker.Config, h worker.Handler) (stop func()) {
	t.Helper()
	cfg.Logger = quiet
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx, cfg, h) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func statsFor(t *testing.T, st store.Store, queue string) store.QueueStats {
	t.Helper()
	all, err := st.Stats(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range all {
		if q.Queue == queue {
			return q
		}
	}
	return store.QueueStats{Queue: queue}
}

// M2 done-criterion: 1,000 no-op jobs through the real API all end done.
func TestThousandJobsEndToEnd(t *testing.T) {
	forEachStore(t, func(t *testing.T, st store.Store) {
		h := start(t, st, server.Config{})
		ctx := context.Background()
		const n = 1000
		ids := make([]int64, 0, n)
		for i := 0; i < n; i++ {
			r, err := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "noop", Payload: []byte(fmt.Sprint(i))})
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, r.Id)
		}
		var ex execLog
		for w := 0; w < 2; w++ {
			runWorker(t, worker.Config{Client: h.client, Queue: "noop", Concurrency: 8}, func(ctx context.Context, j *worker.Job) error {
				ex.add(j.ID)
				return nil
			})
		}
		waitFor(t, 60*time.Second, "all jobs done", func() bool { return statsFor(t, st, "noop").Done == n })
		for _, id := range ids {
			j, err := h.client.GetJob(ctx, &queuev1.GetJobRequest{Id: id})
			if err != nil || j.State != store.StateDone {
				t.Fatalf("job %d: %v %v", id, j, err)
			}
			if ex.get(id) < 1 {
				t.Fatalf("job %d done but never executed", id)
			}
		}
		if got := h.m.Totals()[metrics.Acked]; got != n {
			t.Fatalf("acked counter = %d, want %d", got, n)
		}
	})
}

// Worker slow, not dead: its lease expires, another worker runs the job, and
// the slow worker's late Ack is rejected. The duplicate execution is visible.
func TestStalledWorkerAckRejected(t *testing.T) {
	forEachStore(t, func(t *testing.T, st store.Store) {
		h := start(t, st, server.Config{Default: server.QueueConfig{MaxAttempts: 5, BackoffBase: time.Millisecond, BackoffCap: time.Millisecond}})
		ctx := context.Background()
		r, err := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "slow"})
		if err != nil {
			t.Fatal(err)
		}
		var ex execLog
		started := make(chan struct{})
		release := make(chan struct{})
		runWorker(t, worker.Config{Client: h.client, Queue: "slow", Visibility: 150 * time.Millisecond, Heartbeat: -1},
			func(ctx context.Context, j *worker.Job) error {
				ex.add(j.ID)
				close(started)
				<-release // stalls well past its visibility timeout
				return nil
			})
		<-started
		var fastToken atomic.Value
		runWorker(t, worker.Config{Client: h.client, Queue: "slow", Visibility: time.Minute, PollMin: 10 * time.Millisecond},
			func(ctx context.Context, j *worker.Job) error {
				ex.add(j.ID)
				fastToken.Store(j.LeaseToken)
				return nil
			})
		waitFor(t, 10*time.Second, "re-leased job done", func() bool { return statsFor(t, st, "slow").Done == 1 })
		close(release)
		waitFor(t, 5*time.Second, "stale ack rejected", func() bool { return h.m.Totals()[metrics.StaleLease] == 1 })
		j, _ := st.Get(ctx, r.Id)
		if j.State != store.StateDone || j.LeaseToken != fastToken.Load() || j.Attempts != 2 {
			t.Fatalf("job: %+v", j)
		}
		if ex.get(r.Id) != 2 {
			t.Fatalf("executions = %d, want 2 (one duplicate)", ex.get(r.Id))
		}
	})
}

// Heartbeats keep a job that outlives its visibility timeout leased.
func TestHeartbeatKeepsLongJob(t *testing.T) {
	forEachStore(t, func(t *testing.T, st store.Store) {
		h := start(t, st, server.Config{})
		ctx := context.Background()
		r, _ := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "long"})
		var ex execLog
		for w := 0; w < 2; w++ {
			runWorker(t, worker.Config{Client: h.client, Queue: "long", Visibility: 150 * time.Millisecond, Heartbeat: 40 * time.Millisecond, PollMin: 10 * time.Millisecond},
				func(ctx context.Context, j *worker.Job) error {
					ex.add(j.ID)
					time.Sleep(700 * time.Millisecond)
					return nil
				})
		}
		waitFor(t, 10*time.Second, "long job done", func() bool { return statsFor(t, st, "long").Done == 1 })
		if ex.get(r.Id) != 1 || h.m.Totals()[metrics.LeaseExpired] != 0 {
			t.Fatalf("executions=%d lease_expired=%d; heartbeat did not hold the lease", ex.get(r.Id), h.m.Totals()[metrics.LeaseExpired])
		}
	})
}

// A poison job is retried up to max_attempts and lands in the DLQ with its
// last error; replay runs it again.
func TestPoisonJobDeadLetters(t *testing.T) {
	forEachStore(t, func(t *testing.T, st store.Store) {
		h := start(t, st, server.Config{Queues: map[string]server.QueueConfig{
			"poison": {MaxAttempts: 3, BackoffBase: 10 * time.Millisecond, BackoffCap: 20 * time.Millisecond}}})
		ctx := context.Background()
		r, _ := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "poison"})
		var ex execLog
		var fail atomic.Bool
		fail.Store(true)
		runWorker(t, worker.Config{Client: h.client, Queue: "poison", PollMin: 5 * time.Millisecond, PollMax: 20 * time.Millisecond},
			func(ctx context.Context, j *worker.Job) error {
				ex.add(j.ID)
				if fail.Load() {
					return fmt.Errorf("attempt %d failed", j.Attempt)
				}
				return nil
			})
		waitFor(t, 10*time.Second, "job dead", func() bool { return statsFor(t, st, "poison").Dead == 1 })
		dead, err := h.client.ListDead(ctx, &queuev1.ListDeadRequest{Queue: "poison"})
		if err != nil || len(dead.Jobs) != 1 {
			t.Fatal(dead, err)
		}
		if d := dead.Jobs[0]; d.Id != r.Id || d.Attempts != 3 || d.LastError != "attempt 3 failed" {
			t.Fatalf("dead job: %+v", d)
		}
		if ex.get(r.Id) != 3 {
			t.Fatalf("executions = %d, want 3", ex.get(r.Id))
		}
		fail.Store(false)
		if _, err := h.client.Replay(ctx, &queuev1.ReplayRequest{Id: r.Id}); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 10*time.Second, "replayed job done", func() bool { return statsFor(t, st, "poison").Done == 1 })
	})
}

func TestIdempotentEnqueueOverAPI(t *testing.T) {
	forEachStore(t, func(t *testing.T, st store.Store) {
		h := start(t, st, server.Config{})
		var wg sync.WaitGroup
		ids := make([]int64, 20)
		var created atomic.Int32
		for i := range ids {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r, err := h.client.Enqueue(context.Background(), &queuev1.EnqueueRequest{Queue: "idem", IdempotencyKey: "invoice-7"})
				if err != nil {
					t.Error(err)
					return
				}
				ids[i] = r.Id
				if r.Created {
					created.Add(1)
				}
			}()
		}
		wg.Wait()
		for _, id := range ids {
			if id != ids[0] {
				t.Fatalf("ids differ: %v", ids)
			}
		}
		if created.Load() != 1 || h.m.Totals()[metrics.Deduped] != 19 {
			t.Fatalf("created=%d deduped=%d", created.Load(), h.m.Totals()[metrics.Deduped])
		}
	})
}

// A delayed job never runs before run_at.
func TestDelayedJobOverAPI(t *testing.T) {
	forEachStore(t, func(t *testing.T, st store.Store) {
		h := start(t, st, server.Config{})
		ctx := context.Background()
		r, _ := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "later", DelayMs: 400})
		j, _ := h.client.GetJob(ctx, &queuev1.GetJobRequest{Id: r.Id})
		ranAt := make(chan time.Time, 1)
		runWorker(t, worker.Config{Client: h.client, Queue: "later", PollMin: 5 * time.Millisecond, PollMax: 10 * time.Millisecond},
			func(ctx context.Context, _ *worker.Job) error { ranAt <- time.Now(); return nil })
		select {
		case at := <-ranAt:
			if at.Before(time.UnixMilli(j.RunAtMs)) {
				t.Fatalf("ran at %v, before run_at %v", at, time.UnixMilli(j.RunAtMs))
			}
		case <-time.After(10 * time.Second):
			t.Fatal("delayed job never ran")
		}
	})
}

// The SDK's graceful shutdown waits for in-flight handlers and acks them.
func TestWorkerGracefulShutdown(t *testing.T) {
	h := start(t, teststores.Memory(t), server.Config{})
	ctx := context.Background()
	r, _ := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "drain"})
	started := make(chan struct{})
	stop := runWorker(t, worker.Config{Client: h.client, Queue: "drain"}, func(ctx context.Context, j *worker.Job) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		return nil
	})
	<-started
	stop() // returns only after the handler finished and its Ack was sent
	j, _ := h.store.Get(ctx, r.Id)
	if j.State != store.StateDone {
		t.Fatalf("job after graceful worker shutdown: %+v", j)
	}
}

// blockingStore holds Enqueue until released, to observe server draining.
type blockingStore struct {
	store.Store
	entered, release chan struct{}
}

func (b *blockingStore) Enqueue(ctx context.Context, p store.EnqueueParams) (int64, bool, error) {
	close(b.entered)
	<-b.release
	return b.Store.Enqueue(ctx, p)
}

// Graceful server shutdown (the sequence cmd/queued runs) lets an in-flight RPC finish.
func TestServerGracefulStopDrainsInFlight(t *testing.T) {
	bs := &blockingStore{Store: teststores.Memory(t), entered: make(chan struct{}), release: make(chan struct{})}
	h := start(t, bs, server.Config{})
	rpcDone := make(chan error, 1)
	go func() {
		_, err := h.client.Enqueue(context.Background(), &queuev1.EnqueueRequest{Queue: "q"})
		rpcDone <- err
	}()
	<-bs.entered
	stopped := make(chan struct{})
	go func() { h.gs.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("GracefulStop returned while an RPC was in flight")
	case <-time.After(150 * time.Millisecond):
	}
	close(bs.release)
	if err := <-rpcDone; err != nil {
		t.Fatalf("in-flight RPC failed during drain: %v", err)
	}
	<-stopped
}

func TestValidation(t *testing.T) {
	h := start(t, teststores.Memory(t), server.Config{})
	ctx := context.Background()
	cases := []struct {
		name string
		call func() error
	}{
		{"bad queue name", func() error {
			_, err := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "no spaces"})
			return err
		}},
		{"empty queue", func() error { _, err := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{}); return err }},
		{"payload too big", func() error {
			_, err := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "q", Payload: make([]byte, server.MaxPayloadBytes+1)})
			return err
		}},
		{"key too long", func() error {
			_, err := h.client.Enqueue(ctx, &queuev1.EnqueueRequest{Queue: "q", IdempotencyKey: strings.Repeat("k", 300)})
			return err
		}},
		{"lease batch too big", func() error {
			_, err := h.client.Lease(ctx, &queuev1.LeaseRequest{Queue: "q", MaxJobs: 5000})
			return err
		}},
		{"visibility too short", func() error {
			_, err := h.client.Lease(ctx, &queuev1.LeaseRequest{Queue: "q", VisibilityTimeoutMs: 1})
			return err
		}},
	}
	for _, c := range cases {
		if code := status.Code(c.call()); code != codes.InvalidArgument {
			t.Errorf("%s: code %v, want InvalidArgument", c.name, code)
		}
	}
	if _, err := h.client.Ack(ctx, &queuev1.AckRequest{Id: 999, LeaseToken: "x"}); status.Code(err) != codes.NotFound {
		t.Errorf("ack unknown job: %v", err)
	}
}

func httpDo(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

func TestHTTPAPI(t *testing.T) {
	h := start(t, teststores.Memory(t), server.Config{Queues: map[string]server.QueueConfig{"web": {MaxAttempts: 1}}})
	u := h.http.URL
	if code, body := httpDo(t, "POST", u+"/v1/jobs", `{"queue":"web","payload":"hello","idempotency_key":"a"}`); code != 201 || !strings.Contains(body, `"id":1`) {
		t.Fatalf("enqueue: %d %s", code, body)
	}
	if code, _ := httpDo(t, "POST", u+"/v1/jobs", `{"queue":"web","payload":"hello","idempotency_key":"a"}`); code != 200 {
		t.Fatalf("duplicate enqueue: %d, want 200", code)
	}
	if code, body := httpDo(t, "GET", u+"/v1/jobs/1", ""); code != 200 || !strings.Contains(body, `"payload":"hello"`) {
		t.Fatalf("get: %d %s", code, body)
	}
	for _, bad := range []string{`{`, `{"queue":"web","extra":1}`, `{"queue":"bad name"}`} {
		if code, _ := httpDo(t, "POST", u+"/v1/jobs", bad); code != 400 {
			t.Errorf("bad body %q: %d, want 400", bad, code)
		}
	}
	if code, _ := httpDo(t, "GET", u+"/v1/jobs/abc", ""); code != 400 {
		t.Errorf("bad id: %d", code)
	}
	if code, _ := httpDo(t, "GET", u+"/v1/jobs/42", ""); code != 404 {
		t.Errorf("missing job: %d", code)
	}
	// Fail the job once (max_attempts 1) so it is dead, then replay it over HTTP.
	l, err := h.client.Lease(context.Background(), &queuev1.LeaseRequest{Queue: "web"})
	if err != nil || len(l.Jobs) != 1 {
		t.Fatal(l, err)
	}
	if _, err := h.client.Nack(context.Background(), &queuev1.NackRequest{Id: 1, LeaseToken: l.Jobs[0].LeaseToken, Error: "<script>x</script>"}); err != nil {
		t.Fatal(err)
	}
	if code, body := httpDo(t, "GET", u+"/v1/dead?queue=web", ""); code != 200 || !strings.Contains(body, `"attempts":1`) {
		t.Fatalf("dead: %d %s", code, body)
	}
	if code, _ := httpDo(t, "POST", u+"/v1/dead/1/replay", ""); code != 200 {
		t.Fatalf("replay: %d", code)
	}
	if code, _ := httpDo(t, "POST", u+"/v1/dead/1/replay", ""); code != 409 {
		t.Fatalf("replay of a ready job: %d, want 409", code)
	}
	if code, body := httpDo(t, "GET", u+"/v1/stats", ""); code != 200 || !strings.Contains(body, `"ready":1`) {
		t.Fatalf("stats: %d %s", code, body)
	}
	if code, body := httpDo(t, "GET", u+"/metrics", ""); code != 200 || !strings.Contains(body, `queue_jobs{queue="web",state="ready"} 1`) {
		t.Fatalf("metrics: %d %s", code, body)
	}
	if code, body := httpDo(t, "GET", u+"/dashboard", ""); code != 200 || !strings.Contains(body, "textContent") {
		t.Fatalf("dashboard: %d", code)
	}
	if code, _ := httpDo(t, "GET", u+"/readyz", ""); code != 200 {
		t.Fatalf("readyz: %d", code)
	}
}
