# Design note: lease/ack state machine and safety invariants

## States and transitions

| From | Event | To | Guard (all checked in one atomic store operation) |
|---|---|---|---|
| — | `Enqueue` | `ready` | With an idempotency key already present in the queue: no new row, the existing id is returned. |
| `ready` | `Lease` | `leased` | `run_at <= now()` and `attempts < max_attempts`. Sets `attempts += 1`, a fresh random `lease_token`, `lease_expires_at = now() + visibility`. Postgres claims rows with `FOR UPDATE SKIP LOCKED`. |
| `leased` | `Heartbeat` | `leased` | Token matches. Sets `lease_expires_at = now() + extend`. |
| `leased` | `Ack` | `done` | Token matches. The token stays on the row, so the acking attempt is recorded. |
| `leased` | `Nack` | `ready` | Token matches and `attempts < max_attempts`. `run_at = now() + U[0, min(cap, base * 2^(attempts-1)))`. |
| `leased` | `Nack` | `dead` | Token matches and `attempts >= max_attempts`. |
| `leased` | `Reap` | `ready` / `dead` | `lease_expires_at < now()`; same backoff/dead rule as `Nack`, `last_error = 'lease expired'`. |
| `dead` | `Replay` | `ready` | Resets `attempts` to 0. |
| `done` | `Purge` | (deleted) | `finished_at < now() - retention`. Dead jobs are kept. |

`now()` is always the store's clock (the database for Postgres), never a worker's.

A lease that has expired but has not been reaped yet can still be acked or heartbeated by its holder: nobody else holds the job, so accepting the result is safe and saves a duplicate run. Once the reaper or a new lease takes the job, the old token stops matching.

## Why the token matters

Every `Ack`, `Nack` and `Heartbeat` names the lease token. A worker that stalled past its visibility timeout, whose job was then re-leased to someone else, gets `ErrStaleLease` and cannot change the job. This protects queue state only; side effects the stale worker already caused are not undone, which is why handlers must be idempotent.

## Safety invariants (asserted by the chaos suite)

1. Every acknowledged `Enqueue` ends in exactly one terminal state: `done` or `dead`.
2. No job is silently dropped: the set of enqueued ids equals the set of terminal ids.
3. A job is `done` only if a worker's `Ack` succeeded with its current lease token. Checked by matching the token kept on each done row against the tokens workers logged before calling `Ack`.
4. A job is never started more than `max_attempts` times by the queue (`attempts <= max_attempts`, and executions logged by workers per job never exceed it).
5. Duplicate executions are allowed, and they are counted and reported.
