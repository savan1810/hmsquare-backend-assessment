# Orders Ingestion Service

A NestJS service that accepts an orders CSV file (~10,000 rows), stores it in **Google Cloud Storage using Application Default Credentials**, and ingests it in the background into a **sharded PostgreSQL** cluster using streaming parsing, validation and batched, transactional upserts.

| | |
|---|---|
| Runtime | Node.js 22, TypeScript, NestJS 12 (ESM) |
| Database | PostgreSQL 16, raw SQL via `pg` (no ORM) |
| Cloud | Google Cloud Storage via `@google-cloud/storage` + ADC |
| Parsing | `busboy` (streaming multipart), `csv-parse` (streaming CSV) |
| Logging | `pino` / `nestjs-pino` structured JSON logs with request ids |

---

## Contents

1. [Architecture](#1-architecture)
2. [Quick start](#2-quick-start)
3. [Google Cloud Storage and ADC](#3-google-cloud-storage-and-adc)
4. [API reference](#4-api-reference)
5. [Sharding strategy](#5-sharding-strategy)
6. [Database schema](#6-database-schema)
7. [Ingestion pipeline](#7-ingestion-pipeline)
8. [Reliability: retries, idempotency, failure handling](#8-reliability-retries-idempotency-failure-handling)
9. [Logging and observability](#9-logging-and-observability)
10. [Design decisions and trade-offs](#10-design-decisions-and-trade-offs)
11. [Project structure](#11-project-structure)
12. [Configuration reference](#12-configuration-reference)

---

## 1. Architecture

```mermaid
flowchart LR
    Client -->|POST /upload-orders<br/>multipart CSV| API

    subgraph API [API process]
        Upload[UploadsController<br/>busboy stream]
    end

    Upload -->|stream + SHA-256| GCS[(GCS bucket)]
    Upload -->|insert job 'queued'| Meta[(meta DB<br/>upload_jobs<br/>rejected_rows)]

    subgraph Worker [Worker - in-process or separate]
        Claim[WorkerService<br/>FOR UPDATE SKIP LOCKED]
        Ingest[IngestionService<br/>stream → parse → validate → batch]
    end

    Meta -->|claim job| Claim --> Ingest
    GCS -->|read stream| Ingest
    Ingest -->|rejected rows| Meta
    Ingest -->|route by hash customer_id| Router{ShardRouter}
    Router --> S0[(shard 0)]
    Router --> S1[(shard 1)]
    Router --> S2[(shard 2)]
```

**Request flow**

1. `POST /upload-orders` streams the multipart body through `busboy` straight into a GCS write stream. A pass-through transform computes the SHA-256 checksum and byte count on the fly. The file is **never held in memory**.
2. A row is inserted into `upload_jobs` (meta DB) with status `queued`, and the API responds **`202 Accepted`** with the job id and a status URL.
3. A worker claims the job (`SELECT … FOR UPDATE SKIP LOCKED`), **streams the file back from GCS**, parses it row by row, validates each row, and accumulates valid rows into batches of 1,000.
4. Each batch is split by shard (hash of `customer_id`) and written to every shard **in parallel**, as a single multi-row `UPSERT` inside a transaction per shard.
5. Invalid rows are stored in `rejected_rows` with line number, raw data and per-field errors. Progress counters are updated after every batch.
6. The client polls `GET /upload-orders/:jobId` for status and statistics.

The worker runs inside the API process by default (simple local setup) or as its own process (`npm run start:worker`) for independent scaling. Both use the same code.

---

## 2. Quick start

### Prerequisites

- Node.js **22+**
- [Docker](https://www.docker.com/products/docker-desktop/) for Option A (recommended). Option B needs nothing else.
- For real Google Cloud Storage (Option C): Google Cloud SDK (`gcloud`) and a bucket you can write to.

Options A and B both run everything on your machine: four PostgreSQL 16 instances (meta + 3 shards on ports 5432-5435) and a local Cloud Storage emulator ([fake-gcs-server](https://github.com/fsouza/fake-gcs-server), which implements the GCS JSON API) on port 4443. They use the same ports and credentials, so the same `.env` works for both. The application code is identical to production; only `.env` differs.

Common setup:

```bash
npm install
cp .env.example .env
```

In `.env` set:

```
GCS_BUCKET=local-orders-bucket
GCS_EMULATOR_HOST=http://localhost:4443
```

### Option A: Docker Compose (recommended)

```bash
npm run docker:up       # starts Postgres x4 + GCS emulator, waits until healthy, creates the bucket
npm run migrate         # creates the tables on every database
npm run start:dev       # API on http://localhost:3005 (+ in-process worker)
```

- Everything runs in the background from `docker-compose.yml`; no terminals need to stay open.
- Data lives in named Docker volumes and survives restarts. `npm run docker:down` stops everything; `docker compose down -v` also deletes the data.
- Only the infrastructure runs in Docker; the API runs on the host so `start:dev` keeps hot reload.

### Option B: without Docker (npm scripts)

The same infrastructure, started by Node scripts, so nothing besides Node.js has to be installed. In three terminals:

```bash
npm run db:local        # terminal 1: PostgreSQL 16 on ports 5432-5435 (meta + 3 shards)
npm run gcs:local       # terminal 2: GCS emulator on :4443, creates the bucket
npm run migrate         # terminal 3: creates the tables on every database
npm run start:dev       #             API on http://localhost:3005 (+ in-process worker)
```

- `npm run db:local` downloads PostgreSQL 16 binaries (the `embedded-postgres` dev dependency) and keeps its data in `.local-postgres/`.
- `npm run gcs:local` downloads the official fake-gcs-server release for your OS on first run, **verifies its SHA-256 checksum**, starts it and creates the bucket from `GCS_BUCKET`. Uploaded objects are stored as plain files under `.gcs-emulator/data/<bucket>/`, so you can open them in a file browser, and they survive restarts.
- Both folders are git-ignored. Keep terminals 1 and 2 open; stop each process with Ctrl+C.
- Do not run Option A and Option B at the same time: they use the same ports.

### About the GCS emulator

When `GCS_EMULATOR_HOST` is set, `StorageService` sends requests to the emulator with a placeholder local token, and the app logs a warning at startup so it is never used by accident.

> Why a separate `GCS_EMULATOR_HOST` instead of the library's `STORAGE_EMULATOR_HOST`? The library switches to emulator mode whenever that variable is *defined*, even when it is empty, and v9 of the client still requests ADC credentials against custom endpoints. An explicit, opt-in setting avoids both surprises.

### Option C: real Google Cloud Storage with ADC

```bash
gcloud auth application-default login
```

In `.env`, leave `GCS_EMULATOR_HOST` **empty** and set `GCS_BUCKET` and `GCP_PROJECT_ID` (see [section 3](#3-google-cloud-storage-and-adc)). Start only the databases, then migrate and start the app as above:

- with Docker: `docker compose up -d --wait postgres-meta postgres-shard-0 postgres-shard-1 postgres-shard-2`
- without Docker: `npm run db:local` (skip `npm run gcs:local`)

### Using your own PostgreSQL

Any PostgreSQL 14+ works. Create the four databases and point `META_DATABASE_URL` / `SHARD_DATABASE_URLS` at them. They can live on one server or on four; sharding is purely connection-string based, so the code path is identical:

```sql
CREATE DATABASE orders_meta;
CREATE DATABASE orders_shard_0;
CREATE DATABASE orders_shard_1;
CREATE DATABASE orders_shard_2;
```

### Try it

Upload the bundled sample file (10,000 rows, ~2% intentionally invalid):

```bash
curl -F "file=@sample-data/orders.csv" http://localhost:3005/upload-orders
curl http://localhost:3005/upload-orders/<jobId>
curl http://localhost:3005/metrics
```

With the emulator, list the stored objects at `http://localhost:4443/storage/v1/b/local-orders-bucket/o`.

Generate a different dataset: `npm run generate:orders -- --rows 50000 --invalid-ratio 0.05 --out sample-data/big.csv`.

---

## 3. Google Cloud Storage and ADC

The storage client is created with **no credentials in code**:

```ts
new Storage(buildStorageOptions(config.gcs));   // { projectId } only, unless GCS_EMULATOR_HOST is set
```

The Google auth library then resolves **Application Default Credentials** in this order:

1. `GOOGLE_APPLICATION_CREDENTIALS` environment variable, if set
2. The user credentials file created by `gcloud auth application-default login`
3. The attached service account from the metadata server (Cloud Run, GKE Workload Identity, GCE)

### Local setup

```bash
gcloud auth login
gcloud config set project <PROJECT_ID>
gcloud auth application-default login
gcloud auth application-default set-quota-project <PROJECT_ID>

gcloud storage buckets create gs://<BUCKET> --location=<REGION> --uniform-bucket-level-access
```

Your user needs `roles/storage.objectAdmin` on the bucket (create, read and delete objects). The `/health` check calls `bucket.exists()`, which also needs `storage.buckets.get` (included in `roles/storage.admin`, or grant `roles/storage.legacyBucketReader`).

### Production

Deploy to Cloud Run or GKE with a dedicated service account (Workload Identity on GKE) granted `roles/storage.objectAdmin` on the bucket. No key file is created or shipped. The same code picks the identity up from the metadata server.

### Secret hygiene

- No service account key files are used or committed; `.gitignore` blocks `*.json.key`, `*-credentials.json`, `service-account*.json` and `application_default_credentials.json`.
- `.env` is git-ignored; only `.env.example` (no secrets) is committed.

### Object layout

```
gs://<bucket>/orders/uploads/<yyyy-mm-dd>/<jobId>/<sanitised-filename>.csv
```

The job id in the path makes object names unique and traceable to the job. The original filename and job id are also stored as object metadata.

---

## 4. API reference

All responses are JSON. Errors use NestJS's standard shape: `{ "statusCode", "message", "error" }`. Every response carries an `x-request-id` header (taken from the request header if present).

### `POST /upload-orders`

`multipart/form-data` with the CSV in a field named **`file`**.

| Status | Meaning |
|---|---|
| `202 Accepted` | File stored in GCS, job queued. `Location` header points to the status URL. |
| `200 OK` | The exact same file (same SHA-256) was already uploaded; the existing job is returned (`meta.duplicate: true`). |
| `400` | No `file` field, empty file, or malformed multipart body |
| `413` | File larger than `MAX_UPLOAD_SIZE_MB` |
| `415` | Not `multipart/form-data`, or not a `.csv` file |
| `502` | Upload to GCS failed (e.g. missing ADC credentials, bucket permissions) |

```json
{
  "message": "File stored in GCS and queued for processing",
  "data": {
    "id": "4fa04e20-2dc0-46c4-ae02-818a73b17191",
    "status": "queued",
    "originalFilename": "orders.csv",
    "gcsUri": "gs://my-bucket/orders/uploads/2026-12-03/4fa04e20-.../orders.csv",
    "fileSizeBytes": 896954,
    "checksumSha256": "…",
    "attempts": 0,
    "maxAttempts": 3,
    "stats": { "totalRows": 0, "validRows": 0, "rejectedRows": 0, "insertedRows": 0, "updatedRows": 0 },
    "lastError": null
  },
  "meta": { "duplicate": false, "statusUrl": "/upload-orders/4fa04e20-2dc0-46c4-ae02-818a73b17191" }
}
```

### `GET /upload-orders/:jobId`

Job status (`queued` → `processing` → `completed` | `failed`), attempt count, live progress counters and the last error. `400` for a non-UUID id, `404` if unknown.

### `GET /upload-orders/:jobId/rejected-rows?limit=50&offset=0`

Rows that failed validation, with their CSV line number, raw values and every field error:

```json
{
  "data": [
    {
      "lineNumber": 57,
      "rawData": { "order_id": "…", "customer_id": "", "order_date": "…", "order_amount": "12.00", "status": "shipped" },
      "errors": [{ "field": "customer_id", "message": "is required" }]
    }
  ],
  "meta": { "total": 173, "limit": 50, "offset": 0 }
}
```

### `GET /orders/:orderId` (bonus)

Looks the order up on **all shards in parallel** (scatter-gather; see trade-offs). `meta.shard` shows which shard held it.

### `GET /orders?customerId=&limit=50&offset=0` (bonus)

Routed to **exactly one shard** using the same hash as the writer, ordered by `order_date DESC`. `customerId` is required (`400` otherwise), `limit` is 1–100.

### `GET /health`

Checks meta DB, every shard and GCS (each with a 3 s timeout). `200 {"status":"ok"}` or `503 {"status":"degraded"}` with per-dependency status, latency and error.

### `GET /metrics`

Jobs by status, orders per shard (shows the data distribution), process memory and worker counters (`jobsCompleted`, `jobsRetried`, `jobsFailed`, `rowsProcessed`).

---

## 5. Sharding strategy

**Approach:** application-level sharding across **multiple independent PostgreSQL databases**, with routing logic in the application.

**Shard key:** `customer_id`.

### How a row is routed

```
bucket = first 4 bytes of md5(customer_id)  mod  1024          (logical bucket, 0..1023)
shard  = floor(bucket × SHARD_COUNT / 1024)                    (contiguous bucket ranges)
```

With 3 shards: buckets `0–341 → shard 0`, `342–682 → shard 1`, `683–1023 → shard 2`.

This is implemented in `src/database/shard-router.ts` (a pure class with no I/O) and used by `DatabaseService`, which owns one connection pool per shard. `OrdersService` is the **only** place that knows about shards; the rest of the application is unaware of them.

### Why `customer_id`

- **Locality for the main query pattern.** All orders of a customer live on one shard, so `GET /orders?customerId=` hits exactly one database and can use a local composite index.
- **Even distribution.** With many customers, a hash spreads load evenly. The bundled sample (2,000 customers, ~9,800 valid orders) lands as roughly 3,300 / 3,100 / 3,400 rows per shard.
- **No hot shard over time.** Time-based sharding on `order_date` would send all current writes to the newest shard.

### Why logical buckets instead of `hash % shardCount`

Plain modulo remaps ~75% of keys when going from 3 to 4 shards. Here the hash maps to a **fixed** set of 1,024 buckets, and only the bucket → shard mapping changes. The bucket number is **stored on every row** (`orders.bucket`, indexed), so rebalancing is a controlled, incremental data move:

1. Pick buckets to move to the new shard (e.g. 256 of them).
2. Copy `WHERE bucket IN (…)` to the new shard, then switch the mapping for those buckets.
3. Delete the moved rows from the old shard.

In production the bucket → shard map would live in a config table, so that only chosen buckets move. This is the same idea as Vitess/Citus "virtual shards".

### Trade-offs of this key

- **Lookups by `order_id` alone must scatter** to all shards (done in parallel with `Promise.all`; one indexed PK lookup per shard). This is fine for a handful of shards. At larger scale, add an `order_id → shard` lookup table or encode the shard into newly generated order ids.
- **`order_id` uniqueness is enforced per shard.** The same `order_id` with a *different* `customer_id` would land on a different shard. The shard key is treated as immutable, as is standard for sharded systems; a global uniqueness check would need the lookup table above.
- **A very large single customer** cannot be split across shards. For B2B data with whale customers, a compound key (`customer_id` + time bucket) would be considered.
- **No cross-shard transactions.** Each shard commits independently. Correctness comes from idempotent upserts and job retries instead of two-phase commit (see section 8).

---

## 6. Database schema

Migrations are plain SQL in `db/migrations/{meta,shard}` and are applied by `npm run migrate` (`src/database/migrator.ts`). The runner tracks applied files in `schema_migrations`, runs each file in a transaction, applies the shard migrations to **every** shard, and takes a `pg_advisory_lock` so concurrent deploys cannot run the same migration twice.

### Shard databases: `orders`

```sql
CREATE TABLE orders (
    order_id       VARCHAR(64)    PRIMARY KEY,
    customer_id    VARCHAR(64)    NOT NULL,
    order_date     TIMESTAMPTZ    NOT NULL,
    order_amount   NUMERIC(14, 2) NOT NULL CHECK (order_amount >= 0),
    status         VARCHAR(20)    NOT NULL CHECK (status IN ('pending','processing','shipped','delivered','cancelled','refunded')),
    bucket         SMALLINT       NOT NULL,
    upload_job_id  UUID,
    created_at     TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ    NOT NULL DEFAULT now()
);
CREATE INDEX idx_orders_customer_date ON orders (customer_id, order_date DESC);
CREATE INDEX idx_orders_bucket        ON orders (bucket);
```

| Decision | Reason |
|---|---|
| `NUMERIC(14,2)` for money | Exact decimal arithmetic. Amounts are kept as **strings** end to end in Node, so there are no floating-point rounding errors. |
| `TIMESTAMPTZ` | Stores an absolute instant (UTC). Inputs without an offset are interpreted as UTC by the validator. |
| `VARCHAR(64)` ids | The spec allows "String / UUID"; this accepts both and bounds index size. |
| `CHECK` constraints | Defence in depth: the application validates, the database refuses anything that slips through. |
| `(customer_id, order_date DESC)` index | Serves "orders of a customer, newest first" as an index range scan, with no sort step. |
| `bucket` column + index | Enables bucket-by-bucket rebalancing (section 5). |
| `upload_job_id` | Lineage: which file last wrote this row. |
| Only 3 indexes | Every extra index slows down bulk inserts; indexes match the actual query patterns only. |

### Meta database: `upload_jobs`, `rejected_rows`

- `upload_jobs`: one row per uploaded file. It holds the GCS location, SHA-256 checksum, status, attempts and `max_attempts`, `run_after` (retry backoff), `locked_by`/`locked_at` (worker lease), progress counters, `last_error` and timestamps.
  - A **partial unique index** on `checksum_sha256 WHERE status <> 'failed'` makes duplicate uploads idempotent, while still allowing a failed file to be uploaded again.
  - `idx_upload_jobs_pickup (status, run_after, created_at)` serves the worker's claim query.
- `rejected_rows`: `(job_id, line_number)` is unique, so a retried job never stores the same rejected row twice. `raw_data` and `errors` are `JSONB`.

Job metadata lives in a separate database from the orders. It is low-volume and not sharded, and keeping it apart means shards contain only business data.

---

## 7. Ingestion pipeline

```
GCS read stream ─► csv-parse (streaming) ─► async iterator ─► OrderRowDto (class-validator)
                                                                 │
                                       valid ────────────────────┤──────── invalid
                                          ▼                                   ▼
                              orderBatch (≤ 1000)                    rejectedBatch (≤ 1000)
                                          │                                   │
                       group by shard + dedupe order_id                       │
                                          │                                   ▼
                 per shard, in parallel: BEGIN; UPSERT … UNNEST(…); COMMIT    rejected_rows
                                          │
                               update job progress (+ lease heartbeat)
```

- **Streaming end to end with backpressure.** `stream.pipeline(gcsStream, csvParser, async consumer)`: the consumer `await`s each batch write, which pauses the parser, which pauses the GCS download. Memory stays flat regardless of file size: at most one batch of rows is held at a time.
- **Batch upsert in one statement per shard:**

  ```sql
  INSERT INTO orders (…)
  SELECT … FROM UNNEST($1::varchar[], $2::varchar[], $3::timestamptz[], $4::numeric[], $5::varchar[], $6::smallint[]) AS o(…)
  ON CONFLICT (order_id) DO UPDATE SET …
  WHERE (orders.customer_id, orders.order_date, orders.order_amount, orders.status)
        IS DISTINCT FROM (EXCLUDED.customer_id, …)
  RETURNING (xmax = 0) AS inserted
  ```

  - `UNNEST` with array parameters sends **7 parameters regardless of batch size**. This avoids PostgreSQL's 65,535 bind-parameter limit and gives one reusable query plan.
  - The `WHERE … IS DISTINCT FROM` clause skips rows that did not change, so no dead tuples are written on re-imports.
  - `RETURNING (xmax = 0)` tells inserted rows (`true`) from updated ones, which feeds `insertedRows` / `updatedRows`.
  - Duplicate `order_id`s inside one batch are collapsed in memory (last one wins) before the insert, because `ON CONFLICT DO UPDATE` cannot touch the same row twice in one statement.
- **Validation** uses a class-validator DTO (`src/ingestion/dto/order-row.dto.ts`), the same mechanism as the HTTP query DTOs. Each row is trimmed and transformed into an `OrderRowDto`, and *every* invalid field is reported, not just the first:
  - `order_id` and `customer_id`: required, 1–64 characters, `[A-Za-z0-9_-]`.
  - `order_date`: ISO 8601 date or timestamp. It rejects impossible dates such as `2024-02-30` (which JavaScript's `Date` would silently roll over to March 1st), and treats timestamps without an offset as UTC (`Date` would use the server's local time zone).
  - `order_amount`: non-negative decimal with at most 2 decimals and 12 integer digits (matches `NUMERIC(14,2)`).
  - `status`: one of the allowed values, case-insensitive.
- **Header handling.** Headers are normalised (`Order ID`, `orderId`, `order-id` → `order_id`). The spec's typo `order_amout` is accepted as an alias for `order_amount`. A UTF-8 BOM (common in Excel exports) is stripped. Missing required columns fail the job **permanently**, with no retries, since retrying cannot fix the file.
- **Malformed CSV rows** (e.g. broken quoting) are skipped by the parser and recorded as rejected rows with the parser's error message, instead of failing the whole file.

Measured on a developer laptop against PostgreSQL 16: the 10,000-row sample is uploaded and fully ingested in roughly 1–3 seconds, depending on machine load. DTO validation accounts for about 0.3 s of that per 10,000 rows.

---

## 8. Reliability: retries, idempotency, failure handling

### Background job queue in PostgreSQL

The queue is the `upload_jobs` table, which avoids running Redis just for this:

```sql
UPDATE upload_jobs SET status = 'processing', attempts = attempts + 1, locked_by = $1, locked_at = now(), …
WHERE id = (
  SELECT id FROM upload_jobs
  WHERE (status = 'queued' AND run_after <= now())
     OR (status = 'processing' AND locked_at < now() - $lockTimeout)
  ORDER BY created_at LIMIT 1
  FOR UPDATE SKIP LOCKED
) RETURNING …;
```

- `FOR UPDATE SKIP LOCKED` lets any number of workers poll concurrently without picking the same job.
- **Lease and heartbeat:** `locked_at` is refreshed after every batch. If a worker crashes, its job becomes claimable again once `WORKER_LOCK_TIMEOUT_MS` has passed.
- **Fencing:** every state change (`updateProgress`, `markCompleted`, `markForRetry`, `markFailed`) includes `AND locked_by = <this worker>`. A worker that lost its lease (e.g. after a long GC pause) notices this and stops, instead of overwriting the new owner's state.
- **Low latency:** the upload endpoint wakes the in-process worker immediately; polling (`WORKER_POLL_INTERVAL_MS`) is only the fallback.
- **Graceful shutdown:** on `SIGTERM` the worker stops claiming new jobs and finishes in-flight ones, then the DB pools close (Nest lifecycle hooks, `enableShutdownHooks()`).

### Retries at two levels

| Level | What | How |
|---|---|---|
| Batch | A single shard write fails with a **transient** error (connection reset, deadlock `40P01`, serialization `40001`, admin shutdown `57P01`, too many connections `53300`) | `withRetry`: up to 3 retries with exponential backoff + jitter. Each attempt is a fresh transaction. |
| Job | Anything else fails (GCS read error, DB down for longer, bug) | Job goes back to `queued` with `run_after = now() + backoff`, up to `JOB_MAX_ATTEMPTS`; then `failed` with `last_error`. |
| None | **Permanent** errors (invalid CSV header) | `PermanentJobError` marks the job `failed` immediately. |

### Idempotency: why retries are safe

- **Rows:** writes are upserts keyed by `order_id`, so reprocessing a file (after a crash halfway, or a retry) converges to the same final state. There are no duplicates and no lost updates.
- **Rejected rows:** unique on `(job_id, line_number)` with `ON CONFLICT DO NOTHING`.
- **Files:** the SHA-256 checksum is computed while streaming. Uploading the exact same file again returns the existing job (`200`, `duplicate: true`) and deletes the redundant GCS object. A *failed* job does not block a re-upload.
- **Cross-shard consistency:** a batch may commit on shard 0 and fail on shard 1. Instead of distributed transactions (two-phase commit adds coordinator complexity and holds locks across databases), the system relies on **at-least-once processing plus idempotent writes**, which gives the same end result as exactly-once.

### Error handling summary

| Failure | Behaviour |
|---|---|
| Upload to GCS fails | `502`, logged with job id and cause; no job is created |
| Client disconnects mid-upload | Multipart stream errors, the GCS write is aborted (non-resumable upload, so no partial object), `400` |
| File too large | Stream destroyed as soon as the limit is hit, `413` |
| Parsing error in a row | Row stored in `rejected_rows`, processing continues |
| Missing columns | Job `failed` permanently with a clear `lastError` |
| DB insert failure | Batch retry, then job retry with backoff, then `failed` |
| Worker crash | Lease expires, another worker re-runs the job idempotently |

---

## 9. Logging and observability

Structured JSON logs via `pino`. In development set `LOG_PRETTY=true` for readable output. Key events:

| Event | Example message | Fields |
|---|---|---|
| Upload start / end | `Upload to GCS started` / `Upload to GCS finished` | `jobId`, `objectName`, `uri`, `sizeBytes`, `durationMs` |
| Upload failure | `Upload to GCS failed` | `jobId`, `err` |
| Job lifecycle | `Job processing started` / `Job progress` / `Job processing completed` | `jobId`, `attempt`, `workerId`, row counters, `durationMs`, `rowsPerSecond` |
| Failed records | `Rejected order row` | `jobId`, `line`, `errors` |
| Retries | `Transient error writing batch to shard, retrying` / `Job failed; retry scheduled` | `shardIndex`, `attempt`, `retryInMs` |
| HTTP | automatic request/response logs | `req.id` (also returned as `x-request-id`), method, url, status, response time |

`/health` (dependency checks, suitable for readiness probes) and `/metrics` (job counts, per-shard row counts, worker counters) are exposed as described in section 4. In production the metrics would be exported in Prometheus format and the logs shipped to Cloud Logging, which understands pino's JSON.

---

## 10. Design decisions and trade-offs

| Decision | Alternatives considered | Why |
|---|---|---|
| **NestJS** (modules, DI, lifecycle hooks) | Express | Clear module boundaries, constructor injection makes every service testable with fakes, built-in validation pipes and shutdown hooks. |
| **Raw SQL with `pg`** | Prisma / TypeORM | Bulk `UNNEST` upserts, `RETURNING xmax`, `FOR UPDATE SKIP LOCKED` and one pool per shard are all awkward or impossible through an ORM. The SQL is the part being evaluated, so it is explicit. |
| **CSV only** | Excel | CSV can be truly streamed. `.xlsx` is a ZIP archive that most parsers load fully into memory, which conflicts with the streaming requirement. Excel files can be exported to CSV. |
| **Stream upload straight to GCS** | multer to disk / memory | No temp files, no memory spikes, checksum computed in the same pass. GCS becomes the durable source of truth that any worker can read. |
| **Async processing (`202` + polling)** | Process inside the request | Upload latency no longer depends on file size; failures are retryable; workers scale independently. |
| **Postgres-backed queue** | BullMQ / Redis, Pub/Sub, Cloud Tasks | One less infrastructure component; transactional with job metadata. At much higher throughput, Pub/Sub triggered by GCS object-finalize notifications would be the natural next step. |
| **Application-level sharding** | Native partitioning, Citus | The requirement asks for routing in the application; separate databases scale across machines, unlike partitions on one server. Partitioning by `order_date` *within* each shard is a natural addition for retention once tables grow. |
| **Multi-row `UNNEST` upsert** | `COPY` into a staging table + merge | `COPY` is faster for millions of rows but needs a staging table and a second statement. For 1,000-row batches the upsert is simpler and already fast (about 0.5–1 s of database time per 10k rows). |
| **class-validator DTO for CSV rows** | Hand-written validation function | Same validation style as the HTTP layer and declarative, readable rules. It costs about 0.3 s per 10k rows more than a plain function; at millions of rows a precompiled validator would be the switch. |
| **Batch size 1,000** | Larger / smaller | Balances round trips against transaction size and lock duration. Configurable via `INGEST_BATCH_SIZE`. |
| **Offset pagination** | Keyset pagination | Simpler API. For deep paging, keyset on `(order_date, order_id)` uses the same index and is the planned improvement. |
| **Reject and continue** on bad rows | Fail the whole file | One bad row out of 10,000 should not block the rest. Bad rows are fully traceable via the API. |

### What I would add next

- Persisted bucket → shard map and an online rebalancing tool
- Global `order_id → shard` directory for single-shard id lookups and global uniqueness
- GCS object-finalize notifications → Pub/Sub → workers (also covers uploads made directly to the bucket via signed URLs, bypassing the API for very large files)
- Prometheus metrics (`prom-client`), OpenTelemetry tracing across upload → worker → shard writes
- Authentication and per-tenant rate limiting on the upload endpoint
- Range partitioning by month inside each shard for retention and faster time-range queries

---

## 11. Project structure

```
db/migrations/
  meta/001_create_upload_jobs.sql     upload_jobs + rejected_rows
  shard/001_create_orders.sql         orders table, applied to every shard
src/
  main.ts                             HTTP entry point (+ in-process worker)
  worker.ts                           standalone worker entry point
  migrate.ts                          migration CLI entry point
  app.module.ts                       root module of the API process
  worker-app.module.ts                root module of the standalone worker process
  config/
    config.module.ts                  global module exposing APP_CONFIG
    configuration.ts                  typed, validated environment configuration
  common/                             errors, retry/backoff, pagination DTO, logger module
  database/
    database.module.ts                global module
    database.service.ts               meta pool, one pool per shard, routing, transactions
    shard-router.ts                   hash(customer_id) → bucket → shard
    migrator.ts                       SQL migration runner (meta + every shard)
  storage/
    storage.module.ts
    storage.service.ts                GCS upload/download via ADC, checksum meter
  jobs/
    jobs.module.ts
    jobs.service.ts                   upload_jobs queue + rejected_rows (meta DB)
    dto/upload-job.dto.ts
  uploads/
    uploads.module.ts
    uploads.controller.ts             POST /upload-orders, GET /upload-orders/:jobId[/rejected-rows]
    uploads.service.ts                streaming multipart → GCS → job
  orders/
    orders.module.ts
    orders.controller.ts              GET /orders, GET /orders/:orderId
    orders.service.ts                 sharded batch upserts and queries
    dto/list-orders-query.dto.ts, dto/order.dto.ts
  ingestion/
    ingestion.module.ts
    ingestion.service.ts              CSV parsing pipeline, batching
    dto/order-row.dto.ts              class-validator DTO for one CSV row
  worker/
    worker.module.ts
    worker.service.ts                 background job loop, retries, leases
  health/
    health.module.ts
    health.controller.ts              GET /health, GET /metrics
    health.service.ts
scripts/generate-orders.mjs           sample data generator (streams to disk)
docker-compose.yml                    npm run docker:up, Postgres x4 + GCS emulator in Docker (Option A)
scripts/local-postgres.mjs            npm run db:local, the 4 local PostgreSQL instances without Docker (Option B)
scripts/fake-gcs.mjs                  npm run gcs:local, downloads (checksum-verified) and runs the GCS emulator (Option B)
sample-data/orders.csv                10,000-row sample with intentionally invalid rows
```

---

## 12. Configuration reference

All configuration comes from environment variables (see `.env.example`). Values are validated at startup, and the process refuses to start with a clear message if something is missing or malformed.

| Variable | Default | Description |
|---|---|---|
| `PORT` | `3005` | HTTP port |
| `LOG_LEVEL` / `LOG_PRETTY` | `info` / `false` | Pino level; pretty output for local development |
| `META_DATABASE_URL` | required | Meta database (jobs, rejected rows) |
| `SHARD_DATABASE_URLS` | required | Comma-separated shard URLs. **Order defines the shard index.** |
| `DB_POOL_SIZE` | `10` | Max connections per pool (per shard) |
| `SHARD_BUCKET_COUNT` | `1024` | Logical buckets. Fixed for the life of the data. |
| `GCS_BUCKET` | required | Target bucket |
| `GCP_PROJECT_ID` | (from ADC) | Optional explicit project |
| `GCS_UPLOAD_PREFIX` | `orders/uploads` | Object name prefix |
| `MAX_UPLOAD_SIZE_MB` | `50` | Upload size limit |
| `INGEST_BATCH_SIZE` | `1000` | Rows per batch / transaction |
| `RUN_WORKER_IN_PROCESS` | `true` | Run the worker inside the API process |
| `WORKER_CONCURRENCY` | `2` | Jobs processed in parallel per process |
| `WORKER_POLL_INTERVAL_MS` | `2000` | Fallback polling interval |
| `WORKER_LOCK_TIMEOUT_MS` | `300000` | Lease after which a stuck job is reclaimed |
| `JOB_MAX_ATTEMPTS` | `3` | Attempts before a job is marked `failed` |
| `JOB_RETRY_BASE_DELAY_MS` | `5000` | Base for exponential job retry backoff |
| `GCS_EMULATOR_HOST` | empty | Local development only: URL of the GCS emulator (`http://localhost:4443`). Empty means real GCS with ADC. |
