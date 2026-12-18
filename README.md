# RiskFlow

RiskFlow records payment requests through a Go API and scores fraud risk asynchronously. PostgreSQL stores each payment and its outbox event in one transaction. A Python worker combines Redis features, rules and an XGBoost model, then publishes an explainable decision through Kafka.

## Follow a payment retry

[Configure the project](#local-configuration), [start the stack](#start-the-stack) and run the [payment example](#create-a-payment) twice with the same body and idempotency key. Compare the payment IDs, then [retrieve the payment](#retrieve-a-payment).

## Engineering evidence

Use a [disposable database](#go-verification) for the Go integration tests.

- **Concurrent retries.** [Send 32 requests with one idempotency key and two amounts](#competing-amounts-on-one-key). One creates a payment, 15 replay it and 16 return a conflict.
- **Consumer recovery.** Compare a [simulated offset commit failure](#decision-recovery-after-a-failed-offset-commit) with a [live local consumer restart](docs/demo.md#rehearse-a-decision-consumer-outage). The [CI workflow](.github/workflows/ci.yml) checks the restart script’s safeguards offline.
- **Review queue.** [Inspect the PostgreSQL plans](docs/review-queue-benchmark.md) to see how the existing partial index lets the query stop after 50 pending reviews.

The [local HTTP benchmark](docs/benchmarks.md#payment-acceptance-load) ran three times with 250 unique payments and 25 concurrent requests per run. Median throughput was 145 requests/s. The median of the three p95 acceptance times was 35.6 ms. These timings exclude downstream scoring.

```mermaid
flowchart LR
    client[Payment client] --> api[Go payment API]
    api -->|payment + outbox| postgres[(PostgreSQL)]
    postgres --> publisher[Outbox publisher]
    publisher -->|payments.created| kafka[(Kafka)]
    kafka --> risk[Python rules + XGBoost]
    risk <--> redis[(Redis features)]
    risk -->|risk.decisions| kafka
    kafka --> consumer[Decision consumer]
    consumer --> postgres
    kafka --> spark[Spark streaming]
    spark --> parquet[(Parquet + checkpoints)]
    postgres --> dashboard[Next.js operations dashboard]
```

Detailed guides:

- [system architecture and reliability boundaries](docs/architecture.md);
- [database diagram and transaction boundaries](docs/database.md);
- [PowerShell API examples](docs/api-examples.md);
- [failure behavior and measured recovery evidence](docs/reliability.md);
- [two-minute recruiter and five-minute technical demos](docs/demo.md);
- [reproducible tests and benchmarks](docs/benchmarks.md);
- [Goldman Sachs technical interview pack](docs/interview-pack.md);
- [evidence-backed resume bullets](docs/resume.md);
- [final rehearsal evidence and project-freeze runbook](docs/project-freeze.md).

## Requirements

- Docker Desktop with Linux containers
- Go 1.26 or newer for local development
- Python 3.13 for direct risk-service development
- Node.js 24 for direct dashboard development
- PowerShell 7 for the documented Windows commands

## Local configuration

Docker Compose reads `.env`; the Go and Python applications do not load it directly. Environment variables are the applications' only configuration source.

```powershell
Copy-Item .env.example .env
```

Use a URL-safe local PostgreSQL password because Compose constructs database URLs from the individual PostgreSQL variables. Never commit `.env`.

For a direct local Go run, set the database URL explicitly:

```powershell
$env:DATABASE_URL = "postgres://riskflow:your_local_password@localhost:5432/riskflow?sslmode=disable"
$env:HTTP_ADDR = ":8080"
$env:REVIEW_AUTH_CREDENTIALS_JSON = '[{"reviewer_id":"local-reviewer","role":"risk_reviewer","token":"replace_with_reviewer_token_32_chars"}]'
Push-Location services/payment-api
go run ./cmd/api
Pop-Location
```

## Start the stack

From the repository root:

```powershell
docker compose up -d --build
docker compose ps
```

Open the operational dashboard at `http://localhost:3000`. Its server-side `DASHBOARD_API_TOKEN` must match one configured read-only reviewer/auditor credential; the token is never sent to browser JavaScript.

The one-shot `migrate` container runs all pending migrations before the payment API starts. The API never applies migrations itself.

## Health checks

```powershell
Invoke-RestMethod http://localhost:8080/healthz
Invoke-RestMethod http://localhost:8080/readyz
```

- `/healthz` reports whether the API process is alive and never queries PostgreSQL.
- `/readyz` reports whether PostgreSQL can answer within the configured readiness timeout.

## Observability

The Go API emits structured JSON request logs, returns a UUIDv4 `X-Request-ID`, and reuses that identifier as the payment event `trace_id`. A valid caller-supplied UUIDv4 is preserved; arbitrary values are replaced so they cannot inject log content or create unsafe trace identifiers.

Prometheus-compatible metrics are exposed at:

- payment API: `http://localhost:8080/metrics`;
- outbox publisher: port `9091` inside its container;
- risk-decision consumer: port `9092` inside its container.

The worker ports are intentionally internal-only in Compose. Prometheus can scrape them over the Compose network, while local verification can run `wget` inside each container. Metrics cover normalized HTTP routes and latency, in-flight requests, outbox state and publish outcomes, decision persistence outcomes and latency, retry stages, approximate consumer lag, rejected records, and pending reviews. Labels are limited to known routes, states, outcomes, stages, topics, and partitions—never payment, event, customer, or request IDs.

PostgreSQL-backed gauges use a separate one-second deadline. If PostgreSQL is unavailable, `/metrics` stays responsive and reports `riskflow_postgres_metrics_collection_success 0` without exporting stale queue counts. See [observability and metrics](docs/observability.md) for metric names, scrape examples, and failure semantics.

## Create a payment

Amounts use integer minor units, so `1250` means USD 12.50 rather than a floating-point value.

```powershell
$headers = @{
    "Idempotency-Key" = "checkout-2026-0001"
    "Content-Type" = "application/json"
}
$body = @{
    customer_id = "customer-1"
    merchant_id = "merchant-1"
    device_id = "device-1"
    amount_minor = 1250
    currency = "USD"
    country = "IN"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri http://localhost:8080/v1/payments -Headers $headers -Body $body
```

The first request returns `201 Created`. Repeating the normalized payment with the same key returns `200 OK` and the original payment ID. Reusing the key for different payment fields returns a typed `409 Conflict`.

The request fingerprint is SHA-256 over validated, normalized fields in a fixed order; insignificant JSON whitespace, object-key order, and lowercase currency/country codes do not change it.

## Retrieve a payment

Use the UUID returned by the create endpoint:

```powershell
$paymentID = "10000000-0000-4000-8000-000000000001"
Invoke-RestMethod -Method Get -Uri "http://localhost:8080/v1/payments/$paymentID"
```

A stored payment returns `200 OK`. A valid UUID with no corresponding payment returns the typed error `payment_not_found` with `404 Not Found`. A malformed UUID returns `invalid_payment_id` with `400 Bad Request` without querying PostgreSQL.

## Outbox publisher

The `outbox-publisher` is a separate Go process. It claims one unpublished row with PostgreSQL `FOR UPDATE SKIP LOCKED`, publishes a versioned envelope to the `payments.created` Kafka topic, and sets `published_at` only after Kafka acknowledges the record.

The Kafka record key is the payment ID, which keeps events for one payment on the same partition. Delivery is at least once: a crash after Kafka accepts a record but before PostgreSQL commits can cause the same `event_id` to be delivered again. Consumers must therefore store or otherwise deduplicate processed event IDs.

The envelope contains `event_id`, `event_type`, `aggregate_id`, `schema_version`, `occurred_at`, `trace_id`, and the domain `payload` object. Kafka failures leave the outbox row unpublished and are retried with exponential backoff capped by `OUTBOX_RETRY_MAX_BACKOFF`.

Delivery state is stored on each outbox row. `delivery_attempts`, `last_attempt_at`, `last_error`, and `next_attempt_at` make failures observable and ensure retry timing survives a worker restart. Transient broker failures are retried indefinitely rather than discarded. Structurally invalid or unsupported events are quarantined with `dead_lettered_at` so they cannot block valid events behind them.

Useful operational queries:

```sql
SELECT COUNT(*) AS pending_events
FROM outbox_events
WHERE published_at IS NULL AND dead_lettered_at IS NULL;

SELECT id, event_type, delivery_attempts, last_error, dead_lettered_at
FROM outbox_events
WHERE dead_lettered_at IS NOT NULL
ORDER BY dead_lettered_at DESC;
```

PostgreSQL row locks allow multiple publisher processes to share the backlog safely:

```powershell
docker compose up -d --scale outbox-publisher=2
```

## Rules and ML risk worker

The Python `risk-service` validates `payments.created` envelopes before using them. It atomically records each source `event_id` and updates customer velocity, seen-device, and first-observed-country features in Redis. A replay returns the cached feature snapshot instead of incrementing velocity twice.

Rules produce `ALLOW`, `REVIEW`, or `BLOCK`, a score from 0 to 100, readable reason codes, `rules-v1`, and a UTC decision timestamp. Current signals are:

- high or extreme amount;
- five-minute customer velocity;
- a newly observed device;
- a country different from the customer's first observed country;
- explicitly configured merchant IDs and countries.

`RISKY_MERCHANT_IDS` and `HIGH_RISK_COUNTRIES` default to empty because the project has no authoritative risk list. Failure-history rules are intentionally deferred until a trustworthy failure/decision history exists. The first observed country is an online heuristic, not verified customer residency.

The second layer loads `xgb-synthetic-v1`. It scores the same amount, velocity, device, and cross-border features used during training. A model score above its validation-selected threshold may escalate `ALLOW` to `REVIEW`; only rules can directly `BLOCK`. Each schema-v2 decision includes the final score, rule score, model score and probability, threshold, reason codes, rule version, and model version.

The model was trained on 50,000 reproducible fictional payments with a 60/20/20 train/validation/test split. Its measured synthetic test results are precision `0.133333`, recall `0.506887`, F1 `0.211130`, PR-AUC `0.198821`, and ROC-AUC `0.764561`. These are synthetic-data engineering results, not real banking performance. See [the model documentation](docs/ml-model.md) for the cost assumptions, confusion matrix, artifact hashes, reproduction command, and limitations.

The decision is published to `risk.decisions` before the input Kafka offset is committed. A crash in between can publish a duplicate, so each output uses a deterministic decision `event_id` derived from the input `event_id`; downstream consumers must deduplicate it. Invalid event contracts are published to `risk.invalid-events` before their offsets are committed, preventing a poison record from blocking its partition without silently discarding it.

If the model artifact or runtime scorer is unavailable, rules still execute. A deterministic rules `BLOCK` retains precedence; every other uncertain payment becomes `REVIEW` with reason `ML_UNAVAILABLE` and fallback version `ml-unavailable-review-v1`. The complete decision is cached by source event ID before publication, keeping retries stable across worker restarts and model recovery. Redis failure instead pauses processing without committing the Kafka offset because inventing velocity features would be unsafe.

See [reliability and failure behavior](docs/reliability.md) for the dependency matrix, replay guarantees, recovery boundaries, and reproducible checks.

## Decision persistence and controls

The Go `risk-decision-consumer` validates schema-v2 `risk.decisions` records and persists each decision, payment status change, system audit event, manual-review entry, and Kafka ingestion receipt in one PostgreSQL transaction. It commits the Kafka offset only after PostgreSQL commits. A replay creates another ingestion receipt but not another decision, audit event, or review item.

Malformed records and permanent state conflicts are stored as rejected ingestion records with their original bytes and error evidence before their offsets advance. Decision history, ingestion receipts, and audit events are protected from update and deletion by PostgreSQL triggers.

Run the read-only JSON exception report:

```powershell
docker compose run --rm decision-reconciler
```

See [risk decision persistence and reconciliation](docs/decision-persistence.md) for the transaction boundary, table responsibilities, exception types, and inspection queries.

## Manual review controls

The API exposes pending-review work only to bearer credentials configured in `REVIEW_AUTH_CREDENTIALS_JSON`. A `risk_auditor` can list pending work; a `risk_reviewer` can also approve or reject it. Reviewer identity comes from the token mapping, never from a caller-supplied identity header.

```powershell
$reviewToken = "your_local_reviewer_token"
$authHeaders = @{ Authorization = "Bearer $reviewToken" }

Invoke-RestMethod -Method Get `
    -Uri "http://localhost:8080/v1/reviews?limit=50" `
    -Headers $authHeaders

$action = @{
    expected_version = 1
    reason_code = "CUSTOMER_VERIFIED"
} | ConvertTo-Json

Invoke-RestMethod -Method Post `
    -Uri "http://localhost:8080/v1/reviews/$paymentID/approve" `
    -Headers $authHeaders `
    -ContentType "application/json" `
    -Body $action
```

Approval maps the payment from `REVIEW` to `ALLOWED`; rejection maps it to `BLOCKED`. Each request supplies the queue version it observed. If another reviewer wins first, the stale caller receives a typed `409 Conflict` instead of overwriting the first action. The queue update, payment state change, and immutable user audit event share one PostgreSQL transaction.

See [manual-review controls](docs/manual-review-controls.md) for roles, endpoint contracts, reason-code rules, optimistic locking, and operational queries.

## Operational dashboard API

The role-protected `GET /v1/dashboard` endpoint exposes one bounded, read-only operational snapshot for the Next.js dashboard. It includes payment totals/statuses, automated decision counts and average score, recent decisions and reason codes, pending manual reviews, outbox and decision-ingestion failures, reconciliation counts, and the most recently used rule/model versions.

```powershell
$auditorToken = "your_local_auditor_token"
Invoke-RestMethod -Method Get `
    -Uri "http://localhost:8080/v1/dashboard?recent_limit=20" `
    -Headers @{ Authorization = "Bearer $auditorToken" }
```

Core totals are read in one PostgreSQL `REPEATABLE READ`, read-only transaction. Reconciliation uses a separate count-only execution of the existing control rules. See [the operational dashboard API](docs/operational-dashboard-api.md) for field semantics, access control, consistency boundaries, and verification queries.

## Operational dashboard UI

The Next.js control room renders payment volume, decision distribution, pending reviews, processing failures, reconciliation breaks, model/rule versions, and recent explainable decisions from the protected dashboard API. The API token exists only in the Next.js server environment; it is not exposed through a `NEXT_PUBLIC_` variable or client-side fetch.

The local page is an operator demo, not a complete public authentication boundary. Put it behind identity-aware access control before any real deployment. See [the operational dashboard guide](docs/operational-dashboard.md) for configuration, security boundaries, failure behavior, and verification commands.

![RiskFlow operational dashboard](docs/screenshots/operational-dashboard.png)

## Streaming lake ingestion

The `streaming-analytics` service uses Spark Structured Streaming to consume `payments.created` and `risk.decisions` through one Kafka source. It applies explicit schema and field validation before writing curated Parquet datasets. Invalid JSON, unsupported schema versions, missing fields, inconsistent IDs, and invalid scores are written to a separate quarantine dataset with the original Kafka topic, partition, offset, record bytes, and readable error codes.

Each output has its own durable checkpoint under the `streaming_data` Docker volume. After a restart, Spark resumes from the committed Kafka offsets rather than replaying the topic from the configured initial position. Curated events are also deduplicated by `event_id` inside a seven-day event-time watermark.

A fourth checkpointed query writes mergeable daily operational deltas for payment count and minor-unit amount by merchant/country, allow/review/block rates, score buckets, Kafka-to-lake ingestion latency, and quarantine error counts. A deterministic directory per Spark batch makes retrying that batch overwrite its earlier result. Cross-batch rates and averages are recomputed from stored sums and counts, not averaged from per-batch values.

Inspect current curated counts and operational aggregates without changing the stream:

```powershell
docker compose run --rm --no-deps `
    --entrypoint /opt/spark/bin/spark-submit `
    streaming-analytics `
    --master 'local[1]' `
    --conf spark.ui.enabled=false `
    /opt/riskflow/scripts/inspect_output.py `
    /var/lib/riskflow/streaming/data
```

See [streaming analytics](docs/streaming-analytics.md) for schemas, partitions, checkpoint semantics, recovery limits, and verification commands.

## Generate demo payments

With the default `.env.example` thresholds and pinned model, create one `ALLOWED`, one `REVIEW`, and one `BLOCKED` payment through the public API:

```powershell
& .\scripts\generate-demo-payments.ps1
```

The script waits for asynchronous decisions and prints structured JSON containing the payment IDs and outcomes. Supplying the same `-RunId` again safely replays the original three payments instead of inserting duplicates. It never deletes operational data. See [the demo guide](docs/demo.md) for the interview walkthrough and pre-demo checks.

## Reproducible measurements

Run the bounded payment acceptance harness against a ready local stack:

```powershell
& .\scripts\measure-payment-api.ps1 `
    -Requests 250 `
    -Concurrency 25 `
    -Mode Unique

& .\scripts\verify-payment-e2e.ps1
```

The checked-in report contains the exact local environment, per-service test coverage, three load samples, concurrent retry verification, database row counts, and stored event-delay percentiles. These are local measurements rather than production claims. See [reproducible measurements](docs/benchmarks.md).

Run Python verification directly:

```powershell
Push-Location services/risk-service
python -m venv .venv
& .\.venv\Scripts\python.exe -m pip install ".[dev]"
& .\.venv\Scripts\python.exe -m ruff format --check .
& .\.venv\Scripts\python.exe -m ruff check .
$env:TEST_REDIS_URL = "redis://localhost:6379/15"
& .\.venv\Scripts\python.exe -m pytest -q
Pop-Location
```

Reproduce the versioned model from `services/risk-service`:

```powershell
& .\.venv\Scripts\python.exe -m risk_service.training `
    --output-dir artifacts `
    --samples 50000 `
    --seed 20260830
```

## Go verification

**Use a disposable PostgreSQL 17 database only.** Integration helpers truncate payment, outbox and related tables. Apply all migrations to that isolated database first. Never use a shared database or one containing data you need.

### Competing amounts on one key

From the repository root, set `TEST_DATABASE_URL` in your shell to the disposable database URL. Without it, Go skips the database tests. Check for 20 individual passes in the verbose output.

```powershell
if (-not $env:TEST_DATABASE_URL) { throw "Set TEST_DATABASE_URL to a disposable test database" }
go -C services/payment-api test -tags=integration -p=1 -timeout=120s -count=20 -v -run '^TestPostgresConcurrentConflictingAmounts$' ./internal/httpapi
```

Each run releases 32 requests together, 16 for USD 10 and 16 for USD 50. Either amount may win. Expect one 201, 15 matching 200 replays, 16 conflicts (409), one payment and one matching outbox record. This exercises the HTTP handler and PostgreSQL. It does not test downstream Kafka delivery.

### Decision recovery after a failed offset commit

Use the same disposable PostgreSQL setup described above. Run this from the repository root:

```powershell
if (-not $env:TEST_DATABASE_URL) { throw "Set TEST_DATABASE_URL to a disposable test database" }
go -C services/payment-api test -tags=integration -p=1 -timeout=120s -count=20 -v -run '^TestPostgresWorkerRecoversAfterOffsetCommitFailure$' ./internal/decision
```

The first worker persists a REVIEW decision before a controlled consumer fails the offset commit. A fresh worker receives the same record at the same topic, partition and offset. It must classify the delivery as a replay and commit that offset successfully.

Expect 20 passes and no skips. Each run checks that one decision, one audit event, one review item and the original APPLIED receipt remain. A duplicate at a **different** offset gets its own receipt. The test runs the Go worker against PostgreSQL with a simulated Kafka consumer, so it does not exercise broker rebalancing.

### Full Go checks

```powershell
Push-Location services/payment-api
go vet ./...
go mod tidy
go test ./...
if (-not $env:TEST_DATABASE_URL) { throw "Set TEST_DATABASE_URL to a disposable test database" }
go test -tags=integration -count=1 -p=1 ./...
go build ./...
Pop-Location
```

## Migrations

Migrations use `golang-migrate` v4.19.1 and live in `database/migrations` as matching `up` and `down` files. The migration container records the applied version in PostgreSQL's `schema_migrations` table:

```powershell
docker exec riskflow1-postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT version, dirty FROM schema_migrations;"'
```
