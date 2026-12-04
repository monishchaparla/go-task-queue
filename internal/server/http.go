package server

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	queuev1 "github.com/monishchaparla/go-task-queue/gen/queue/v1"
)

//go:embed dashboard.html
var dashboardHTML []byte

// jobJSON is the HTTP form of a job. The payload is a UTF-8 string.
type jobJSON struct {
	ID             int64  `json:"id"`
	Queue          string `json:"queue"`
	Payload        string `json:"payload"`
	State          string `json:"state"`
	Attempts       int32  `json:"attempts"`
	MaxAttempts    int32  `json:"max_attempts"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	LastError      string `json:"last_error,omitempty"`
	RunAtMs        int64  `json:"run_at_ms"`
	CreatedAtMs    int64  `json:"created_at_ms"`
	FinishedAtMs   int64  `json:"finished_at_ms,omitempty"`
}

func fromProto(j *queuev1.Job) jobJSON {
	return jobJSON{ID: j.Id, Queue: j.Queue, Payload: string(j.Payload), State: j.State, Attempts: j.Attempts,
		MaxAttempts: j.MaxAttempts, IdempotencyKey: j.IdempotencyKey, LastError: j.LastError,
		RunAtMs: j.RunAtMs, CreatedAtMs: j.CreatedAtMs, FinishedAtMs: j.FinishedAtMs}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeErr maps a gRPC status error to an HTTP status.
func writeErr(w http.ResponseWriter, err error) {
	st, _ := status.FromError(err)
	code := http.StatusInternalServerError
	switch st.Code() {
	case codes.InvalidArgument:
		code = http.StatusBadRequest
	case codes.NotFound:
		code = http.StatusNotFound
	case codes.FailedPrecondition:
		code = http.StatusConflict
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]string{"error": st.Message()})
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid job id"})
		return 0, false
	}
	return id, true
}

// HTTPHandler serves the convenience HTTP API, health, /metrics and the dashboard.
// There is no authentication: bind it to a trusted network only.
func (s *Server) HTTPHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Queue          string `json:"queue"`
			Payload        string `json:"payload"`
			IdempotencyKey string `json:"idempotency_key"`
			DelayMs        int64  `json:"delay_ms"`
			RunAtMs        int64  `json:"run_at_ms"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, 2*MaxPayloadBytes)
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		resp, err := s.Enqueue(r.Context(), &queuev1.EnqueueRequest{Queue: req.Queue, Payload: []byte(req.Payload),
			IdempotencyKey: req.IdempotencyKey, DelayMs: req.DelayMs, RunAtMs: req.RunAtMs})
		if err != nil {
			writeErr(w, err)
			return
		}
		code := http.StatusCreated
		if !resp.Created {
			code = http.StatusOK
		}
		writeJSON(w, code, map[string]any{"id": resp.Id, "created": resp.Created})
	})
	mux.HandleFunc("GET /v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, ok := pathID(w, r)
		if !ok {
			return
		}
		j, err := s.GetJob(r.Context(), &queuev1.GetJobRequest{Id: id})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, fromProto(j))
	})
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, r *http.Request) {
		stats, err := s.store.Stats(r.Context())
		if err != nil {
			writeErr(w, toStatus(err))
			return
		}
		type q struct {
			Queue           string  `json:"queue"`
			Ready           int64   `json:"ready"`
			Scheduled       int64   `json:"scheduled"`
			Leased          int64   `json:"leased"`
			Done            int64   `json:"done"`
			Dead            int64   `json:"dead"`
			OldestReadyAgeS float64 `json:"oldest_ready_age_seconds"`
		}
		out := []q{}
		for _, st := range stats {
			out = append(out, q{st.Queue, st.Ready, st.Scheduled, st.Leased, st.Done, st.Dead, st.OldestReadyAge.Seconds()})
		}
		writeJSON(w, http.StatusOK, map[string]any{"queues": out, "totals": s.m.Totals(), "now_ms": time.Now().UnixMilli()})
	})
	mux.HandleFunc("GET /v1/dead", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		resp, err := s.ListDead(r.Context(), &queuev1.ListDeadRequest{Queue: r.URL.Query().Get("queue"), Limit: int32(deadLimit(limit))})
		if err != nil {
			writeErr(w, err)
			return
		}
		out := []jobJSON{}
		for _, j := range resp.Jobs {
			out = append(out, fromProto(j))
		}
		writeJSON(w, http.StatusOK, map[string]any{"jobs": out})
	})
	mux.HandleFunc("POST /v1/dead/{id}/replay", func(w http.ResponseWriter, r *http.Request) {
		id, ok := pathID(w, r)
		if !ok {
			return
		}
		if _, err := s.Replay(r.Context(), &queuev1.ReplayRequest{Id: id}); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "state": "ready"})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if _, err := s.store.Stats(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "store unavailable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	if s.m != nil {
		mux.Handle("GET /metrics", promhttp.HandlerFor(s.m.Registry, promhttp.HandlerOpts{}))
	}
	mux.HandleFunc("GET /dashboard", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_, _ = w.Write(dashboardHTML)
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/dashboard", http.StatusFound)
	})
	return mux
}
