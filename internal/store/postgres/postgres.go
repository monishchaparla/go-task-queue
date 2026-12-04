// Package postgres implements store.Store on PostgreSQL. Jobs are claimed
// with FOR UPDATE SKIP LOCKED, and every comparison uses the database clock.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/monishchaparla/go-task-queue/internal/store"
	"github.com/monishchaparla/go-task-queue/migrations"
)

// Store is a PostgreSQL-backed store.Store.
type Store struct {
	pool *pgxpool.Pool
}

var _ store.Store = (*Store)(nil)

// Open connects to dsn and applies pending migrations.
func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	s := &Store{pool: pool}
	if err := s.migrate(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return s, nil
}

// Pool exposes the connection pool for tests and tools.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func (s *Store) Close() error { s.pool.Close(); return nil }

// migrate applies embedded migrations once each, serialized across replicas
// by an advisory lock.
func (s *Store) migrate(ctx context.Context) error {
	names, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(727274)`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	for _, name := range names {
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		sql, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, name); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

const jobCols = `id, queue, payload, state, attempts, max_attempts, COALESCE(lease_token::text, ''),
	lease_expires_at, COALESCE(idempotency_key, ''), COALESCE(last_error, ''),
	run_at, created_at, finished_at`

func scanJob(row pgx.Row, extra ...any) (store.Job, error) {
	var j store.Job
	var exp, fin *time.Time
	dest := append([]any{&j.ID, &j.Queue, &j.Payload, &j.State, &j.Attempts, &j.MaxAttempts, &j.LeaseToken,
		&exp, &j.IdempotencyKey, &j.LastError, &j.RunAt, &j.CreatedAt, &fin}, extra...)
	err := row.Scan(dest...)
	if exp != nil {
		j.LeaseExpiresAt = *exp
	}
	if fin != nil {
		j.FinishedAt = *fin
	}
	return j, err
}

func ms(d time.Duration) int64 { return d.Milliseconds() }

func (s *Store) Enqueue(ctx context.Context, p store.EnqueueParams) (int64, bool, error) {
	var key *string
	if p.IdempotencyKey != "" {
		key = &p.IdempotencyKey
	}
	var runAt *time.Time
	if !p.RunAt.IsZero() {
		runAt = &p.RunAt
	}
	var id int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO jobs (queue, payload, state, run_at, max_attempts, backoff_base_ms, backoff_cap_ms, idempotency_key)
		VALUES ($1, COALESCE($2, ''::bytea), 'ready', COALESCE($3, now() + $4::float8 * interval '1 millisecond'), $5, $6, $7, $8)
		ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING id`,
		p.Queue, p.Payload, runAt, ms(p.Delay), p.MaxAttempts, ms(p.BackoffBase), ms(p.BackoffCap), key).Scan(&id)
	if err == nil {
		return id, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) || key == nil {
		return 0, false, err
	}
	// Duplicate key: ON CONFLICT waited for the winner to commit, so this
	// new statement sees its row.
	err = s.pool.QueryRow(ctx, `SELECT id FROM jobs WHERE queue = $1 AND idempotency_key = $2`, p.Queue, *key).Scan(&id)
	return id, false, err
}

func (s *Store) Lease(ctx context.Context, queue string, n int, visibility time.Duration) ([]store.Job, error) {
	// The claim is a MATERIALIZED CTE joined to the UPDATE. Written as
	// "WHERE id IN (SELECT ... LIMIT n FOR UPDATE SKIP LOCKED)" the planner
	// may re-run the subquery and claim more than n rows (the conformance
	// suite caught Lease(n=1) returning 3 jobs in CI).
	rows, err := s.pool.Query(ctx, `
		WITH picked AS MATERIALIZED (
			SELECT id AS pick_id FROM jobs
			WHERE queue = $1 AND state = 'ready' AND run_at <= now() AND attempts < max_attempts
			ORDER BY run_at, id
			LIMIT $2
			FOR UPDATE SKIP LOCKED)
		UPDATE jobs SET state = 'leased', attempts = attempts + 1, lease_token = gen_random_uuid(),
			lease_expires_at = now() + $3::float8 * interval '1 millisecond', updated_at = now()
		FROM picked WHERE id = pick_id AND state = 'ready'
		RETURNING `+jobCols+`, now()`, queue, n, ms(visibility))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []store.Job
	for rows.Next() {
		var leasedAt time.Time
		j, err := scanJob(rows, &leasedAt)
		if err != nil {
			return nil, err
		}
		j.LeasedAt = leasedAt
		jobs = append(jobs, j)
	}
	sort.Slice(jobs, func(a, b int) bool { return jobs[a].ID < jobs[b].ID })
	return jobs, rows.Err()
}

// leaseMiss tells a stale token apart from a missing job after a guarded update matched no row.
func (s *Store) leaseMiss(ctx context.Context, id int64) error {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1)`, id).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return store.ErrStaleLease
	}
	return store.ErrNotFound
}

// Tokens are compared as text so a malformed token is simply a mismatch, not a cast error.

func (s *Store) Ack(ctx context.Context, id int64, token string) (time.Duration, error) {
	var latencyMs float64
	err := s.pool.QueryRow(ctx, `
		UPDATE jobs SET state = 'done', finished_at = now(), updated_at = now()
		WHERE id = $1 AND state = 'leased' AND lease_token::text = $2
		RETURNING extract(epoch FROM now() - created_at)::float8 * 1000`, id, token).Scan(&latencyMs)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, s.leaseMiss(ctx, id)
	}
	return time.Duration(latencyMs * float64(time.Millisecond)), err
}

// retrySQL moves a job that just finished an attempt either back to ready
// with full-jitter backoff or to dead. It expects a CTE d(id, delay_ms) and $1 = reason.
const retrySQL = `
	UPDATE jobs j SET
		state = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'ready' END,
		run_at = CASE WHEN j.attempts >= j.max_attempts THEN j.run_at ELSE now() + d.delay_ms * interval '1 millisecond' END,
		finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() END,
		lease_expires_at = NULL, last_error = $1, updated_at = now()
	FROM d WHERE j.id = d.id AND j.state = 'leased'
	RETURNING j.state, d.delay_ms`

const delayExpr = `random() * least(backoff_cap_ms, backoff_base_ms * power(2, attempts - 1))`

func (s *Store) Nack(ctx context.Context, id int64, token, reason string) (store.NackResult, error) {
	var res store.NackResult
	var delayMs float64
	err := s.pool.QueryRow(ctx, `
		WITH d AS MATERIALIZED (
			SELECT id, `+delayExpr+` AS delay_ms FROM jobs
			WHERE id = $2 AND state = 'leased' AND lease_token::text = $3 FOR UPDATE)`+retrySQL,
		reason, id, token).Scan(&res.State, &delayMs)
	if errors.Is(err, pgx.ErrNoRows) {
		return res, s.leaseMiss(ctx, id)
	}
	if res.State == store.StateReady {
		res.RetryIn = time.Duration(delayMs * float64(time.Millisecond))
	}
	return res, err
}

func (s *Store) Heartbeat(ctx context.Context, id int64, token string, extend time.Duration) (time.Time, error) {
	var exp time.Time
	err := s.pool.QueryRow(ctx, `
		UPDATE jobs SET lease_expires_at = now() + $3::float8 * interval '1 millisecond', updated_at = now()
		WHERE id = $1 AND state = 'leased' AND lease_token::text = $2
		RETURNING lease_expires_at`, id, token, ms(extend)).Scan(&exp)
	if errors.Is(err, pgx.ErrNoRows) {
		return exp, s.leaseMiss(ctx, id)
	}
	return exp, err
}

func (s *Store) Reap(ctx context.Context, limit int) (store.ReapResult, error) {
	rows, err := s.pool.Query(ctx, `
		WITH d AS MATERIALIZED (
			SELECT id, `+delayExpr+` AS delay_ms FROM jobs
			WHERE state = 'leased' AND lease_expires_at < now()
			ORDER BY lease_expires_at LIMIT $2
			FOR UPDATE SKIP LOCKED)`+retrySQL, "lease expired", limit)
	if err != nil {
		return store.ReapResult{}, err
	}
	defer rows.Close()
	var res store.ReapResult
	for rows.Next() {
		var state string
		var delay float64
		if err := rows.Scan(&state, &delay); err != nil {
			return res, err
		}
		if state == store.StateDead {
			res.Dead++
		} else {
			res.Requeued++
		}
	}
	return res, rows.Err()
}

func (s *Store) Stats(ctx context.Context) ([]store.QueueStats, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT queue,
			count(*) FILTER (WHERE state = 'ready' AND run_at <= now()),
			count(*) FILTER (WHERE state = 'ready' AND run_at > now()),
			count(*) FILTER (WHERE state = 'leased'),
			count(*) FILTER (WHERE state = 'done'),
			count(*) FILTER (WHERE state = 'dead'),
			COALESCE(extract(epoch FROM now() - min(run_at) FILTER (WHERE state = 'ready' AND run_at <= now())), 0)::float8
		FROM jobs GROUP BY queue ORDER BY queue`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.QueueStats
	for rows.Next() {
		var q store.QueueStats
		var age float64
		if err := rows.Scan(&q.Queue, &q.Ready, &q.Scheduled, &q.Leased, &q.Done, &q.Dead, &age); err != nil {
			return nil, err
		}
		q.OldestReadyAge = time.Duration(age * float64(time.Second))
		out = append(out, q)
	}
	return out, rows.Err()
}

func (s *Store) Get(ctx context.Context, id int64) (store.Job, error) {
	j, err := scanJob(s.pool.QueryRow(ctx, `SELECT `+jobCols+` FROM jobs WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return j, store.ErrNotFound
	}
	return j, err
}

func (s *Store) ListDead(ctx context.Context, queue string, limit int) ([]store.Job, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobCols+` FROM jobs
		WHERE state = 'dead' AND ($1 = '' OR queue = $1) ORDER BY finished_at DESC, id DESC LIMIT $2`, queue, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

func (s *Store) Replay(ctx context.Context, id int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET state = 'ready', attempts = 0, run_at = now(), finished_at = NULL, updated_at = now()
		WHERE id = $1 AND state = 'dead'`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	return store.ErrNotDead
}

func (s *Store) Purge(ctx context.Context, olderThan time.Duration, limit int) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		WITH picked AS MATERIALIZED (
			SELECT id AS pick_id FROM jobs WHERE state = 'done' AND finished_at < now() - $1::float8 * interval '1 millisecond'
			LIMIT $2 FOR UPDATE SKIP LOCKED)
		DELETE FROM jobs USING picked WHERE id = pick_id`, ms(olderThan), limit)
	return int(tag.RowsAffected()), err
}
