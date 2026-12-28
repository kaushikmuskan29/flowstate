# FlowState

A distributed job scheduler and workflow engine built with **Node.js, TypeScript, Express, PostgreSQL, Redis (atomic Lua scripts), React, WebSockets, and Docker Compose** — with **no BullMQ, Temporal, or other queue libraries**.

## What It Does
FlowState lets backend applications offload slow or unreliable work into the background. PostgreSQL records job state, while Redis dispatches queued work.

## Demo
- [Watch FlowState Demo](https://drive.google.com/drive/folders/1-URsZKCMf28_qklrDiU4W8Bt9CeUD9xV)

## Architecture

```mermaid
flowchart LR
    Client["App / React Dashboard"] -->|REST + API Key| API["Express API + Reconciler"]
    Client <-->|WebSockets| API
    API -->|"1. Persist (source of truth)"| PG[("PostgreSQL")]
    API -->|"2. Dispatch"| Redis[("Redis + Lua")]
    Workers["Workers (N)"] <-->|"Claim / Lease / Ack"| Redis
    Workers -->|"State / Attempts / Heartbeats"| PG
```

### Core Guarantees
- **PostgreSQL is the source of truth; Redis only dispatches.**
- **Atomic Lua scripts** (`backend/src/lua/scripts.ts`) claim jobs in priority order (`2 → 1 → 0`), promote due delayed jobs, and clean expired leases without race conditions.
- **At-least-once delivery** with API-level `idempotencyKey` deduplication.
- **Queue reconciliation:** the reconciler checks due queued PostgreSQL jobs against Redis and atomically adds jobs missing from ready, delayed, and processing keys. It recovers failed enqueue writes and Redis data loss without adding a duplicate Redis entry.
- **Crash recovery:** workers renew every active job lease in PostgreSQL and Redis. Expired PostgreSQL leases are recovered and requeued (or moved to the DLQ when attempts are exhausted). Integration tests cover two concurrent jobs longer than their lease and killing a worker process during a job.
- **Workflows:** a job with `parentJobId` stays in `pending` until its parent hits `succeeded`, then transitions to `queued` in the same PostgreSQL transaction.

## Tech Stack
| Technology | Role |
| :--- | :--- |
| **Node.js & TypeScript** | API server, reconciler, and background workers |
| **Express & Zod** | REST API, SHA-256 API-key auth, input/env validation |
| **PostgreSQL** | Source of truth (jobs, attempts, workers, API keys, workflows) |
| **Redis + Lua Scripts** | Atomic priority/delayed queues, leases, and DLQ tracking |
| **WebSockets (`ws`)** | Live snapshot streaming to the dashboard |
| **React + Vite** | Real-time dashboard UI |
| **Docker Compose** | Orchestrates Postgres, Redis, API, 2 workers, and Dashboard |
| **Node Test Runner & k6** | Unit/integration tests and load testing |

## Project Structure

```text
flowstate/
├── migrations/001_init.sql         # PostgreSQL schema & partial indexes
├── backend/
│   ├── Dockerfile
│   ├── src/
│   │   ├── config.ts               # Zod-validated env config
│   │   ├── logger.ts               # Structured JSON logger
│   │   ├── backoff.ts              # Exponential backoff + full jitter
│   │   ├── validation.ts           # Request/query Zod schemas
│   │   ├── db.ts                   # pg Pool + migration runner
│   │   ├── lua/scripts.ts          # Atomic Redis Lua scripts
│   │   ├── redis.ts                # ioredis client + custom Lua commands
│   │   ├── queue.ts                # Redis queue wrapper
│   │   ├── jobs.repo.ts            # PostgreSQL repository
│   │   ├── handlers.ts             # Built-in job handlers
│   │   ├── ws.ts                   # WebSocket broadcast hub
│   │   ├── reconciler.ts           # Recovery & delayed-job promoter
│   │   ├── worker.ts               # Worker loop, heartbeats, timeout, shutdown
│   │   ├── server.ts               # Express API + auth + WS
│   │   ├── api-main.ts             # API entrypoint
│   │   ├── worker-main.ts          # Worker entrypoint
│   │   └── migrate-main.ts         # Standalone migration runner
│   └── tests/
│       ├── unit.backoff.test.ts
│       ├── unit.validation.test.ts
│       └── integration.flowstate.test.ts
├── dashboard/                      # Live React + Vite dashboard
├── load-tests/jobs-load.js         # k6 load test script
└── docker-compose.yml              # Postgres, Redis, API, 2 workers, Dashboard
```

## Quick Start (Docker Compose)

```powershell
Copy-Item .env.example .env
docker compose up --build -d
```

- Dashboard: `http://localhost:5173`
- API: `http://localhost:4000`
- Health check: `http://localhost:4000/health`
- Default API key: `fs_dev_local_key_change_me` (override via `FLOWSTATE_API_KEY`)

## API Endpoints

All `/api/*` routes require `x-api-key: <key>` (or `Authorization: Bearer <key>`).

- `GET /health` — health check + Redis queue depth
- `POST /api/jobs` — create job (`type`, `payload`, `priority`, `delayMs`, `runAt`, `timeoutMs`, `maxAttempts`, `idempotencyKey`, `parentJobId`)
- `GET /api/jobs?status=&limit=` — list jobs
- `GET /api/jobs/:id` — job details, attempts, and child jobs
- `GET /api/dlq` — list dead-letter jobs
- `POST /api/jobs/:id/retry` — manually retry a dead-letter job
- `GET /api/workers` — list workers and heartbeats
- `GET /api/stats` — job counts, queue depth, and workers

## Example: Enqueue a Job

```powershell
curl.exe -X POST http://localhost:4000/api/jobs `
  -H "Content-Type: application/json" `
  -H "x-api-key: fs_dev_local_key_change_me" `
  -d '{"type":"email.send","priority":2,"idempotencyKey":"order-101","payload":{"to":"user@example.com"}}'
```

## Tests & Verification

```bash
# Unit tests (no external services needed)
npm run test:unit

# Integration tests (requires PostgreSQL & Redis running)
npm run test:integration

# k6 load test (requires k6 installed and API running)
k6 run -e API_URL=http://localhost:4000 -e API_KEY=fs_dev_local_key_change_me load-tests/jobs-load.js
```

### Verification

- Unit tests cover backoff calculation, request validation, and API-key hashing.
- Integration tests require live PostgreSQL and Redis. They cover idempotency, enqueue recovery, workflow execution, expired-lease recovery, concurrent lease renewal, Redis data loss, ownership checks, claim-before-running recovery, and killing a worker process mid-job.
- Build commands are `npm run build` (backend TypeScript and dashboard Vite build).
- `load-tests/jobs-load.js` is a k6 load test; run it against a live API to measure throughput and p95 latency.

## Design Trade-offs
- **Polling reconciler (2s) vs. CDC/LISTEN-NOTIFY:** simpler and self-healing at the cost of slight extra latency on failure paths.
- **Single-parent workflows vs. full DAGs:** `parent_job_id` models sequential dependencies cleanly; fan-in DAGs would require a separate `job_dependencies` join table.
- **Single-node Redis & PostgreSQL:** ideal for local development and portfolio demos; production HA would require managed Postgres replicas and Redis Sentinel/Cluster (plus hash tags on Redis keys for Lua multi-key slot affinity).
