# HoopQueue: an async NBA model platform (FastAPI · RabbitMQ · Docker)

**Advent 2026 · Day 3 · Basketball · Cloud engineering** · built for the Emirates NBA Cup quarter-finals (4–5 Dec 2026)

Analysts register, get credits, and submit jobs to three basketball models: **live win probability**, a **possession-by-possession Monte Carlo**, and **Elo matchups**. Submitting returns a job id in milliseconds. A queue feeds the work to scalable workers, and the client polls for the result. If a model fails, the credits are refunded automatically.

## What a club would do with this

Every analytics department ends up with models that are too slow, too expensive or too shared to call inline: tracking-data jobs, simulations, video inference. This is the standard shape for serving them. The API never blocks, bursts queue up instead of falling over, workers scale with one flag, and nobody pays for a job that failed.

## Architecture

```mermaid
flowchart LR
  C[client] -- "POST /job (202)" --> J[job-service<br/>producer]
  J -- "GET /model/{name}" --> M[model-service<br/>catalogue + prices]
  J -- "deduct / refund" --> A[account-service<br/>credits]
  J -- "persistent msg" --> Q[(RabbitMQ<br/>job_queue)]
  Q -- "prefetch=1, manual ack" --> W[worker ×N<br/>consumer]
  W -- "POST /predict" --> R[model-runner<br/>wp · sim · elo]
  W -- "refund on failure" --> A
  J & W --- D[(job.db)]
  Q -. "poison messages" .-> DLQ[(job_queue.dead)]
  C -- "GET /job/{id} (poll)" --> J
```

Job lifecycle: `queued → running → done | failed (refunded)`

| Service | Port | Endpoints |
| --- | --- | --- |
| account-service | 6001 | `POST /account` · `GET /account/{id}` · `POST /account/{id}/add_credits` · `POST /account/{id}/deduct_credits` |
| model-service | 6002 | `GET /models` · `GET /model/{shortname}` |
| job-service | 6003 | `POST /job` (optional `Idempotency-Key` header) · `GET /job/{id}` |
| model-runner | 6004 | `POST /predict` |
| worker | none | consumes `job_queue` |
| rabbitmq | 15672 | management UI (guest/guest) |

Every HTTP service also serves `/healthz` and interactive docs at `/docs`.

## The models

| Model | Cost | Inputs | Method |
| --- | --- | --- | --- |
| `wp` | 1 | margin, seconds_left, spread, possession | Stern (1994): final margin ≈ Normal(margin + spread·t + possession value, 13²·t), where t is the fraction of the game left |
| `elo` | 2 | home_elo, away_elo, neutral | Logistic Elo with home court = 70; 28 Elo ≈ 1 point of spread (538's conventions) |
| `sim` | 3 | margin, seconds_left, home/away ORtg, pace, n | Possession-by-possession Monte Carlo with a 2/3/FT shot mix calibrated to ORtg. Gives win %, OT %, and the P10–P90 final margin |

As a check, the two live models agree: up 5 with 2:00 left, `wp` says 97.0% and `sim` says ~94% (it counts possessions and allows OT).

## Run it

```bash
docker compose up --build -d
python smoke_test.py            # the full demo: register, run all three models, run out of credits, top up, double-tap, bad input
python smoke_test.py --refund   # stops the model runner mid-flow, shows the refund, restarts it
docker compose up -d --scale worker=3   # three consumers sharing the queue
python -m pytest -q             # 18 unit/flow tests (no Docker needed)
```

## Engineering decisions (and their trade-offs)

- **Durable queue *and* persistent messages.** A durable queue survives a broker restart but its contents don't; `delivery_mode=Persistent` keeps them.
- **Reconnect-once publishing.** A web producer is idle between requests and the broker drops quiet connections, so `publish_message` tries, reconnects, tries again, then returns 503. If the job can't be queued, it is refunded and marked failed, so the user is never charged for nothing.
- **Validate, charge, record, publish, in that order.** Any failure before publishing returns an error and queues nothing.
- **Manual ack after the result is stored → at-least-once delivery.** A crashed worker's job is redelivered, so the worker skips jobs that are already `done`/`failed` (safe to repeat).
- **`prefetch_count=1`.** Each worker holds one job at a time, so scaled replicas share the load fairly.
- **Dead-letter queue.** An unparseable message is nacked to `job_queue.dead` instead of looping forever.
- **Race-safe credits.** `UPDATE … SET credits = credits − n WHERE credits ≥ n` in one statement. Read-then-write would let two concurrent jobs both spend the last credit.
- **Idempotency keys.** Tapping "run" twice gives one job and one charge.
- **Known trade-off: shared `job.db`.** job-service and worker share one SQLite file (WAL mode). That's fine for one host but not for a cluster. The production fix is Postgres, or giving the worker an API on the job service instead of the database.
- **Consistency vs availability.** If account-service is down, job-service refuses jobs (502) rather than queueing unpaid work. It chooses consistency.

## What's next

In order. Each one is finished when the line after "Done when" is true.

- [ ] **Make the tests pass from a clean clone.** All 18 pass when Pydantic is installed and FastAPI isn't, because the tests then use a stand-in for it. `requirements-dev.txt` doesn't list Pydantic, so 5 fail on a fresh install. With the real FastAPI, 4 fail: they call the endpoint directly, so the idempotency key arrives as a `Header` object. *Done when* the tests go through FastAPI's test client, `pip install -r requirements-dev.txt && pytest -q` gives 18 passes, and GitHub Actions runs it on every push.
- [ ] **Rewrite the possession simulator in Rust.** The Monte Carlo is the slowest model, so it's the one worth moving. Keep the Python version as the reference. *Done when* both agree within simulation error on the same inputs, and the README has a timing table for each.
- [ ] **Move the job store to Postgres.** job-service and the worker share one SQLite file, which only works on one host. *Done when* two workers on different hosts can finish jobs without losing or repeating one.
- [ ] **Add metrics and a dashboard.** Expose queue depth, job time by model, failures and refunds to Prometheus, and chart them in Grafana. *Done when* stopping the model runner shows up on the dashboard and sets off an alert.
- [ ] **Run it on Kubernetes.** Manifests with health checks, and workers that scale on queue depth. *Done when* a burst of jobs on a local cluster adds workers and then removes them.
- [ ] **Load-test it.** *Done when* the README gives jobs per second and the 95th-percentile wait at 1, 3 and 10 workers.
- [ ] Add a licence.

## Concept map: COMP30520 Project 2 ↔ HoopQueue

Use this to study the patterns, then write your own module code. The function names differ on purpose.

| Module concept | Where it lives here |
| --- | --- |
| Look up one row; 404 if missing (Task 1) | `model_service/store.py · get_model` + `main.py · get_model` |
| Validate amount → existence → balance (Task 2) | `account_service/store.py · deduct` |
| Global connection/channel + durable queue (Task 3.1) | `job_service/main.py · setup_rabbitmq_producer` |
| Persistent publish, reconnect once, 503 (Task 3.2) | `job_service/main.py · publish_message` |
| Downstream GET with timeout → 404 / 502 (Task 3.3) | `job_service/main.py · get_model_info` |
| UUID4 insert as "queued" (Task 3.4) | `job_service/store.py · insert` |
| Submit flow; nothing published on error (Task 3.5) | `job_service/main.py · submit_job` |
| Get by id or 404 (Task 3.6) | `job_service/main.py · get_job` |
| Consumer setup (Task 4.1) | `worker_service/main.py · setup_rabbitmq_consumer` |
| Status update: result / error / status only (Task 4.4) | `job_service/store.py · set_status` |
| Call model, success or refund + fail (Task 4.5) | `worker_service/main.py · call_model` |
| Unpack, resolve, run, manual ack (Task 4.6) | `worker_service/main.py · process` |

Extras beyond the brief: idempotency keys, dead-letter queue, prefetch, duplicate-delivery guard, race-safe deduction, refund when publishing fails, health checks, structured logs, worker scaling, fault injection (`FAIL_RATE`).

## Course link

COMP30520 Cloud Computing: containers and Compose (Practicals 1–3), RabbitMQ (Practical 4, Project 2), microservices and cloud-native design (W3–W4), message queues and delivery guarantees (W7), REST, status codes and statelessness (W8), CAP and partitions (W10), observability (W11).

## Testing note

The model maths, storage, producer and consumer logic are unit-tested with fakes (18 tests). The full HTTP + RabbitMQ path is exercised by `smoke_test.py` against the real stack.
