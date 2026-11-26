# Job Queue Distributer

A distributed, asynchronous job processing system built with **Java 21**, **Spring Boot 3.5**, **Apache Kafka** (KRaft mode) and **PostgreSQL 17**. Clients submit jobs over a REST API; independent worker instances process them in parallel with **exponential-backoff retries**, a **dead-letter state** for jobs that keep failing, and **automatic recovery** of jobs stranded by crashed workers.

> **Why this project?** I built it to learn how real systems handle background work reliably: at-least-once delivery, safe concurrent job claiming, retries without retry storms, and recovery from worker crashes.

---

## Table of Contents

- [Features](#features)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Job Lifecycle](#job-lifecycle)
- [Quick Start](#quick-start)
- [API Reference](#api-reference)
- [How It Works](#how-it-works)
- [Fault Tolerance](#fault-tolerance)
- [Design Decisions & Trade-offs](#design-decisions--trade-offs)
- [Database](#database)
- [Configuration](#configuration)
- [Testing](#testing)
- [Project Structure](#project-structure)
- [Known Limitations](#known-limitations)
- [Roadmap](#roadmap)

---

## Features

- **REST API** to submit jobs and query their status (with pagination and status filter)
- **Horizontally scalable workers**: add more worker instances and Kafka distributes the load
- **Safe job claiming** with `SELECT ... FOR UPDATE SKIP LOCKED`, so no two workers process the same job
- **Retries with exponential backoff and jitter** (configurable per job)
- **Dead-letter state** for jobs that exhaust all retries
- **Lock reaper** that recovers jobs stuck in `PROCESSING` after a worker crash
- **Idempotent Kafka producer** to prevent duplicate messages on retries
- **Swagger UI** for interactive API docs
- **One-command local setup** with Docker Compose

---

## Architecture

```
   Client
     │  POST /api/jobs
     ▼
┌──────────────┐   1. save job (QUEUED)    ┌───────────────────┐
│  API Service │ ────────────────────────► │   PostgreSQL 17   │
│  (REST)      │                           │   table: job      │
└──────┬───────┘                           └─────────▲─────────┘
       │ 2. publish JobEvent                         │
       ▼                                             │ claim / complete / fail
┌──────────────────────┐   3. consume      ┌─────────┴─────────┐
│ Kafka 4.0 (KRaft)    │ ────────────────► │  Worker Service   │
│ topic: job_queue     │                   │  (N instances,    │
└──────────────────────┘                   │  group:           │
                                           │  job-workers)     │
                                           │                   │
                                           │  ├─ JobConsumer   │
                                           │  ├─ RetryScheduler│
                                           │  └─ LockReaper    │
                                           └───────────────────┘
```

**Source of truth:** PostgreSQL holds the real job state. Kafka is the delivery channel that tells workers *which* job to look at.

### Modules

| Module     | Purpose                                                                  |
| ---------- | ------------------------------------------------------------------------ |
| **common** | Shared DTOs (`JobEvent`), enums (`JobStatus`), constants (`KafkaTopics`) |
| **api**    | REST API: job creation and query, Kafka producer, exception handling    |
| **worker** | Kafka consumer, job processing, retry scheduler, lock reaper            |

---

## Tech Stack

| Component        | Technology                          |
| ---------------- | ----------------------------------- |
| Language         | Java 21 (LTS)                       |
| Framework        | Spring Boot 3.5.x                   |
| Database         | PostgreSQL 17, Spring Data JPA / Hibernate 6 |
| Message Broker   | Apache Kafka 4.0 (KRaft, no ZooKeeper) |
| API Docs         | SpringDoc OpenAPI (Swagger UI)      |
| Build            | Maven 3.9+ (multi-module)           |
| Containers       | Docker + Docker Compose             |
| Testing          | JUnit 5, Mockito, Testcontainers    |

---

## Job Lifecycle

```mermaid
stateDiagram-v2
    [*] --> QUEUED : job submitted
    QUEUED --> PROCESSING : worker claims job
    PROCESSING --> COMPLETED : success
    PROCESSING --> QUEUED : failure and retries left (after backoff)
    PROCESSING --> DEAD_LETTER : failure and retries exhausted
    PROCESSING --> QUEUED : lock timeout (reaper)
    COMPLETED --> [*]
    DEAD_LETTER --> [*]
```

| Setting          | Default                      | Notes                                   |
| ---------------- | ---------------------------- | --------------------------------------- |
| Max retries      | 3                            | Configurable per job                    |
| Backoff          | 1s → 2s → 4s (±20% jitter)   | `base * 2^retryCount`, randomized       |
| Lock timeout     | 5 minutes                    | Stuck `PROCESSING` jobs are recovered   |
| Retry poll rate  | every 1 second               | `RetryScheduler`                        |
| Reaper poll rate | every 30 seconds             | `LockReaper`                            |

---

## Quick Start

### Prerequisites

- Docker and Docker Compose
- (Optional, for local development) Java 21 and Maven 3.9+

### Run

```bash
git clone https://github.com/Anurag-dev1/job-queue-distributer.git
cd job-queue-distributer

# 1. Start infrastructure
docker compose up -d postgres kafka

# 2. Create the schema (once PostgreSQL is ready)
docker compose exec -T postgres psql -U postgres -d jobqueue < init.sql

# 3. Start all services
docker compose up --build
```

| Service      | URL / Port                                      |
| ------------ | ----------------------------------------------- |
| API          | http://localhost:8080                           |
| Swagger UI   | http://localhost:8080/swagger-ui/index.html     |
| Kafka UI     | http://localhost:8081                           |
| PostgreSQL   | `localhost:5434` (mapped to 5432 in container)  |
| Kafka        | `localhost:9092`                                |

### Scale the workers

```bash
docker compose up --scale worker=3
```

### Stop and clean up

```bash
docker compose down -v
```

---

## API Reference

| Method | Endpoint                       | Description                | Response                     |
| ------ | ------------------------------ | -------------------------- | ---------------------------- |
| `POST` | `/api/jobs`                    | Submit a new job           | `201 Created` with job data  |
| `GET`  | `/api/jobs?page=&size=&status=`| List jobs (paginated)      | `200 OK` with paginated data |
| `GET`  | `/api/jobs/{id}`               | Get job status             | `200 OK` or `404 Not Found`  |

### Create a job

```bash
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{
        "jobType": "email",
        "maxRetries": 3,
        "payload": { "to": "user@example.com", "subject": "Hello" }
      }'
```

### Get job status

```bash
curl http://localhost:8080/api/jobs/{jobId}
```

```json
{
  "status": 200,
  "message": "Success",
  "data": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "jobType": "email",
    "status": "QUEUED",
    "retryCount": 0,
    "maxRetries": 3,
    "payload": { "to": "user@example.com", "subject": "Hello" },
    "createdAt": "2026-07-09T12:00:00Z"
  }
}
```

### Error format

Every error uses the same envelope:

```json
{
  "status": 404,
  "message": "The requested resource was not found.",
  "data": "Job not found with id: 550e8400-e29b-41d4-a716-446655440000"
}
```

| Code | Meaning                                  |
| ---- | ---------------------------------------- |
| 400  | Invalid request body or parameters       |
| 404  | Job not found                            |
| 500  | Unexpected server error                  |

---

## How It Works

### 1. Job submission
`POST /api/jobs` → `JobController` → `JobService.createJob()`, which saves the job in PostgreSQL with status `QUEUED` and publishes a `JobEvent` to the `job_queue` topic. The client gets back `201 Created` immediately; processing happens asynchronously.

### 2. Job processing
1. `JobConsumer` receives an event from the `job_queue` topic.
2. `JobService.claimJob()` runs `SELECT ... FOR UPDATE SKIP LOCKED` so exactly one worker claims the job. If the job is already claimed or finished, the event is safely ignored.
3. The worker sets the status to `PROCESSING` and records `locked_by` and `locked_at`.
4. The job handler runs (currently simulated with a short sleep; plug in real handlers per `jobType`).
5. **Success** → status `COMPLETED`, result stored.
6. **Failure** → `failJob()` increments `retry_count` and schedules `next_retry_at` using exponential backoff with jitter. After the last retry the job becomes `DEAD_LETTER`.

### 3. Retry scheduler
Every second, `RetryScheduler` finds jobs with `status = QUEUED AND next_retry_at <= now()`, clears the retry time and re-publishes them to Kafka. It uses `SKIP LOCKED` too, so multiple worker instances never dispatch the same retry twice.

### 4. Lock reaper
Every 30 seconds, `LockReaper` looks for jobs stuck in `PROCESSING` longer than the lock timeout (the worker most likely crashed). It releases the lock and either re-queues the job or moves it to `DEAD_LETTER` if retries are exhausted.

---

## Fault Tolerance

| Failure                        | Handling                                                            |
| ------------------------------ | ------------------------------------------------------------------- |
| Worker crash while processing  | `LockReaper` recovers the job after the 5-minute lock timeout        |
| Kafka broker restart           | Messages are persisted to disk; clients reconnect automatically      |
| Job handler throws exception   | Retried with exponential backoff and jitter                          |
| Max retries exhausted          | Job moved to `DEAD_LETTER` with `failure_reason` stored              |
| Two workers get the same job   | `SELECT FOR UPDATE SKIP LOCKED` prevents double-claiming             |
| Duplicate Kafka messages       | Idempotent producer plus status check on claim make re-delivery harmless |
| Worker restart / rebalance     | Unacknowledged messages are redelivered; claim step keeps this safe  |

---

## Design Decisions & Trade-offs

| Decision | Why | Trade-off |
| -------- | --- | --------- |
| **PostgreSQL as source of truth, Kafka as notifier** | Job state is queryable, durable and transactional; Kafka gives scalable fan-out | Two systems to keep in sync (see [Known Limitations](#known-limitations)) |
| **`SKIP LOCKED` for claiming** | Lets many workers poll the same table without blocking each other | Row locking adds DB load at very high throughput |
| **At-least-once delivery** | Never loses a job, even on crashes | A job may run more than once, so **handlers must be idempotent** |
| **Exponential backoff + jitter** | Gives failing dependencies time to recover and avoids retry storms | Slower recovery for short transient errors |
| **Lock timeout reaper** | Simple, no heartbeat needed | A crashed worker's job waits up to the timeout before recovery |
| **Manual schema (`ddl-auto: validate`)** | Schema changes are explicit and reviewable | Needs a migration tool as the project grows (see Roadmap) |

---

## Database

Schema is created from `init.sql` at the project root. Hibernate runs with `ddl-auto: validate` to confirm the schema matches the entity on startup.

| Column           | Type         | Notes           |
| ---------------- | ------------ | --------------- |
| `id`             | UUID         | Auto-generated  |
| `job_type`       | VARCHAR(50)  | Required        |
| `status`         | VARCHAR(20)  | Default: QUEUED |
| `retry_count`    | INT          | Default: 0      |
| `max_retries`    | INT          | Default: 3      |
| `payload`        | JSONB        | Default: `{}`   |
| `result`         | JSONB        | Nullable        |
| `failure_reason` | TEXT         | Nullable        |
| `locked_by`      | VARCHAR(100) | Nullable        |
| `locked_at`      | TIMESTAMP    | Nullable        |
| `next_retry_at`  | TIMESTAMP    | Nullable        |
| `created_at`     | TIMESTAMP    | Auto-set        |
| `updated_at`     | TIMESTAMP    | Auto-updated    |

Recommended indexes (they keep the schedulers fast as the table grows):

```sql
CREATE INDEX idx_job_status_next_retry ON job (status, next_retry_at);
CREATE INDEX idx_job_status_locked_at  ON job (status, locked_at);
```

---

## Configuration

All settings are externalized through environment variables. Copy `.env.example` to `.env` in each module and adjust.

| Variable                   | Description                          | Default            |
| -------------------------- | ------------------------------------ | ------------------ |
| `DB_URL`                   | JDBC URL for PostgreSQL              | `jdbc:postgresql://postgres:5432/jobqueue` |
| `DB_USERNAME` / `DB_PASSWORD` | Database credentials              | `postgres` / `postgres` |
| `KAFKA_BOOTSTRAP_SERVERS`  | Kafka broker address                 | `kafka:9092`       |
| `JOB_MAX_RETRIES`          | Default max retries per job          | `3`                |
| `JOB_BACKOFF_BASE_MS`      | Base delay for exponential backoff   | `1000`             |
| `JOB_LOCK_TIMEOUT_MINUTES` | Time before a stuck job is reaped    | `5`                |

> Never commit real credentials. Keep `.env` in `.gitignore` and commit only `.env.example`.

---

## Testing

```bash
# Run all unit and integration tests
./mvnw clean verify

# Run tests for one module
./mvnw test -pl worker
```

What is covered:

- **Unit tests**: backoff calculation, status transitions, service logic (JUnit 5 + Mockito)
- **Integration tests**: claim/complete/fail flow against a real PostgreSQL container (Testcontainers)
- **Concurrency test**: several threads claim the same job and exactly one succeeds

---

## Project Structure

```
job-queue-distributer/
├── pom.xml                      # Parent POM (multi-module)
├── docker-compose.yml           # PostgreSQL, Kafka, Kafka UI, services
├── init.sql                     # Database schema
├── README.md
│
├── common/
│   └── src/main/java/com/anurag/jobqueue/common/
│       ├── constants/KafkaTopics.java
│       ├── dto/JobEvent.java
│       └── enums/JobStatus.java
│
├── api/
│   ├── Dockerfile
│   ├── .env.example
│   └── src/main/java/com/anurag/jobqueue/api/
│       ├── ApiApplication.java
│       ├── config/KafkaConfig.java
│       ├── controller/ (JobController, GlobalExceptionHandler)
│       ├── dto/ (JobRequest, JobResponse, PagedResponse, Response)
│       ├── exception/ (AppException, NotFoundException)
│       ├── kafka/JobProducer.java
│       ├── model/Job.java
│       ├── repository/JobRepository.java
│       └── service/JobService.java
│
└── worker/
    ├── Dockerfile
    ├── .env.example
    └── src/main/java/com/anurag/jobqueue/worker/
        ├── WorkerApplication.java
        ├── config/WorkerInstance.java
        ├── consumer/JobConsumer.java
        ├── model/Job.java
        ├── repository/JobRepository.java
        ├── scheduler/ (LockReaper, RetryScheduler)
        └── service/JobService.java
```

---

## Known Limitations

Being upfront about these shows where the design can grow:

- **Dual-write gap:** the API saves to PostgreSQL and then publishes to Kafka. If the app crashes between the two steps, a job can sit in `QUEUED` without an event. `RetryScheduler`-style re-dispatch of stale `QUEUED` jobs or a **transactional outbox** would close this gap.
- **Handlers must be idempotent:** delivery is at-least-once, so a job can occasionally run twice.
- **No authentication** on the API yet.
- **Job processing is simulated:** real handlers per `jobType` are still to be added.
- **Single Kafka partition/topic:** priority queues and per-tenant fairness are not supported yet.

---

## Roadmap

- [x] Job submission and status API
- [x] Kafka-based dispatch with idempotent producer
- [x] Safe claiming with `SKIP LOCKED`
- [x] Retries with exponential backoff
- [x] Dead-letter state and lock reaper
- [ ] Add jitter to backoff
- [ ] Transactional outbox for reliable publish
- [ ] `POST /api/jobs/{id}/retry` to requeue dead-lettered jobs
- [ ] Pluggable job handlers by `jobType`
- [ ] Idempotency keys on job submission
- [ ] Prometheus metrics and Grafana dashboard (queue depth, retries, latency)
- [ ] Flyway migrations instead of a manual SQL script
- [ ] Job priorities and delayed/scheduled jobs
- [ ] API authentication and rate limiting
- [ ] Load-test results (jobs/sec, p95 latency)

---

## Author

**Anurag** · [LinkedIn](https://www.linkedin.com/in/anuragverma77/) · [GitHub](https://github.com/Anurag-dev1)
