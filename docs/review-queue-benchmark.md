# How the pending review index affects the first 50 results

The existing partial index was useful at both queue densities. PostgreSQL read pending rows in the requested order and looked up matching payments and decisions by primary key. It stopped after 50 matches. With the partial index removed, PostgreSQL scanned the queue and payments, used a hash join, sorted and merged parallel results before looking up the decisions.

## Local observation

PostgreSQL 17.12 on Windows amd64, 50,000 synthetic reviews per scenario. Each row summarizes ten warm measurements of the [repository query](../services/payment-api/internal/review/postgres_repository.go). Times are server execution times from EXPLAIN ANALYZE. Shared hits count buffer accesses and can include repeated visits to the same block.

| Pending | Partial index | Median ms | Range ms | Median shared hits | Shared reads |
|---|---|---:|---:|---:|---:|
| 500 (1%) | Present | 0.3465 | 0.232–0.560 | 402 | 0 |
| 500 (1%) | Removed | 31.4990 | 26.244–133.916 | 2,021 | 0 |
| 25,000 (50%) | Present | 0.2370 | 0.188–0.314 | 356 | 0 |
| 25,000 (50%) | Removed | 42.8875 | 40.828–137.428 | 2,590 | 0 |

Keep the current index for this access pattern. No schema change was needed. The first 50 matches are closer together in the dense fixture. The two densities also differ in physical locality. The unindexed plans included parallel worker overhead and occasional long runs. These observations cover one synthetic distribution, a warm cache and a single client. They cannot predict production API latency, cold reads, concurrent throughput or index write costs.

## Reproduce

Use Go 1.26 and local PostgreSQL 17 binaries with initdb and pg_ctl on PATH. Run as a non-root user from services/payment-api.

~~~sh
go test -tags=reviewbench -count=1 -run '^TestPendingReviewPlans$' -v ./internal/review > plans.log
~~~

The [opt-in test](../services/payment-api/internal/review/queue_benchmark_test.go) starts a password-protected loopback cluster in a temporary directory, checks its data directory and applies the repository migrations. It takes no application database URL. Each scenario uses fresh table storage and ANALYZE. Only the benchmark cluster is used. Test cleanup stops it and removes its files.

Every 100th or second row is pending. Seven pending rows share each timestamp and their UUIDs descend in insertion order, so the 50th result cuts through a tie. Each sample executes the query separately to check all 50 pending IDs against the expected order. The comparison drops only idx_manual_review_queue_pending inside a savepoint, rolls back and checks that the index exists again.

Two warm-up pairs precede ten measured pairs per density. The first configuration alternates each round. Search plans.log for median_ms and plan= to inspect sorted times and JSON plans from EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON). Compare the queue scan, sort, join choices and root shared block counts. Planning, fixture setup, index removal and client-side validation are outside the reported execution time. Planner choices can vary. There is no timing threshold.
