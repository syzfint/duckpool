# DuckPool

**High-Concurrency DuckDB Connection Pool, Async Executor, Crash-Safe Atomic Parquet I/O & Cryptographic Provenance Engine.**

> Extracted from the `ApexMarketEngine` quantitative infrastructure monorepo (with preserved git commit history from October–November 2026).

## Why DuckPool?

Embedding DuckDB inside concurrent FastAPI/async Python services commonly triggers three production failures:
1. **Connection exhaustion & file-lock contention** when each route calls `duckdb.connect()` independently.
2. **Async event-loop stalls** when analytical queries run directly on the ASGI event loop.
3. **Corrupted Parquet reads (`ArrowInvalid`)** when ETL writers overwrite files while readers are scanning them.

DuckPool packages the battle-tested defenses into a lightweight, zero-boilerplate Python library:

| Module | Purpose |
| :--- | :--- |
| `duckpool.pool` | Thread-safe bounded `DuckDBConnectionManager` pool with health checks & pool metrics |
| `duckpool.executor` | `AsyncDuckDBExecutor` offloading blocking DuckDB/Pandas queries to a bounded `ThreadPoolExecutor` |
| `duckpool.atomic_io` | `AtomicParquetWriter` using same-volume `.tmp → os.replace()` with Windows NTFS retry backoff |
| `duckpool.provenance` | `MerkleProvenanceChain` append-only HMAC-SHA256 tamper-evident ledger |
| `duckpool.temporal` | `validate_temporal_joins` lookahead-leakage & schema-drift assertions |
| `duckpool.lakehouse` | `LocalDisaggregatedLakehouse` micro-batched LSM Parquet flusher + DuckDB SQL over tiers |

## Quickstart

```bash
pip install -e ".[dev]"
pytest -q
```

```python
from duckpool import connection_manager, AtomicParquetWriter, MerkleProvenanceChain

with connection_manager.acquire() as conn:
    rows = conn.execute("SELECT 42 AS answer").fetchall()
```

## Concurrency Benchmark

```bash
python benchmarks/fastapi_concurrency.py
```

## Environment Variables

- `DUCKPOOL_MERKLE_KEY` — HMAC secret key for `MerkleProvenanceChain` (generates an ephemeral per-process 256-bit key if unset).
- `ASYNC_DUCKDB_MAX_WORKERS` — Thread-pool size for `AsyncDuckDBExecutor` (default: `4`).
