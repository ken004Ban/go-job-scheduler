# go-job-scheduler

A small, concurrent **job scheduler** written in Go using only the standard library.
Submit jobs over HTTP, a pool of worker goroutines pulls them off a channel-based
queue, processes them, and tracks each job's status through its lifecycle.

This is deliberately scoped to be **small enough to understand fully** while
demonstrating the core concurrency patterns Go is known for. A roadmap for a
distributed, multi-node version is at the bottom.

## What it demonstrates

- **Goroutines** — a fixed pool of workers, each running in its own goroutine.
- **Channels** — a buffered channel is the job queue; closing it cleanly stops the pool.
- **`sync.RWMutex`** — guards the shared job store; readers get value copies, never the
  stored pointer, so the API can read status while workers mutate jobs (verified with `go test -race`).
- **`context`** — cancelling the context (SIGINT/SIGTERM) triggers a graceful shutdown
  that drains in-flight jobs before exiting.
- **Back-pressure** — submissions are rejected with `503` when the queue is full rather
  than blocking the request.

## Architecture

```
HTTP request ──> Submit() ──> [ buffered channel queue ] ──> worker goroutine ─┐
                    │                                          worker goroutine ─┤── process()
                    └─> job stored in map (status: queued)      worker goroutine ─┘     │
                                                                                        v
GET /jobs/{id} <── snapshot copy under RLock <───────────  status: running -> completed/failed
```

## Job lifecycle

```
queued ──> running ──> completed
                   └──> failed
```

## Run locally

```bash
go run .                 # starts on :8080 with 4 workers
# or configure via env:
WORKERS=8 QUEUE_SIZE=200 PORT=9000 go run .
```

## API

| Method | Path          | Description                          |
|--------|---------------|--------------------------------------|
| POST   | `/jobs`       | Submit a job. Body: `{"payload":"…"}`|
| GET    | `/jobs`       | List all jobs                        |
| GET    | `/jobs/{id}`  | Get a single job's status            |
| GET    | `/healthz`    | Health check                         |

```bash
# submit
curl -X POST localhost:8080/jobs -d '{"payload":"send-welcome-email"}'
# check status
curl localhost:8080/jobs/job-1
```

A payload of `"fail"` deliberately exercises the failure path.

## Test

```bash
go test -race ./...      # unit + concurrency tests, race detector on
```

## Deploy (Docker)

Builds to a static binary in a `scratch` image (a few MB):

```bash
docker build -t go-job-scheduler .
docker run -p 8080:8080 -e WORKERS=8 go-job-scheduler
```

Deploys as-is on any container platform (e.g. self-hosted Coolify): point it at this
repo, expose port 8080, set `WORKERS` / `QUEUE_SIZE` as environment variables.

## Roadmap — toward a distributed scheduler

The current design is single-node (in-memory queue and state). A v2 would add:

1. **Durable queue** — replace the in-memory channel with Redis / NATS so jobs survive restarts.
2. **Multiple worker nodes** — workers as separate processes pulling from the shared queue.
3. **Persistent job store** — Postgres for status, history, and retries.
4. **Retries & dead-letter queue** — re-queue failed jobs with backoff; park poison jobs.
5. **Observability** — Prometheus metrics for queue depth, throughput, and failure rate.

These are intentionally *not* built yet: the single-node core is correct, tested, and
explainable, which is the right foundation before adding distributed-systems complexity.
