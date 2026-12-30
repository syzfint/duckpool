<div align="center">

# DuckPool
### High-Concurrency DuckDB Connection Pool, Async Executor, Atomic Parquet I/O & Merkle Provenance Engine

[![CI](https://github.com/syzfint/duckpool/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/syzfint/duckpool/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://python.org)
[![DuckDB](https://img.shields.io/badge/DuckDB-Bounded_Pool-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org)
[![Pytest](https://img.shields.io/badge/Pytest-10%2F10_Passed-00C853?logo=pytest&logoColor=white)](tests/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

<img src="docs/assets/upwork_cover_duckpool.png" alt="DuckPool High-Concurrency Storage Showcase" width="100%" />

</div>

---

> **Provenance:** Extracted from the `ApexMarketEngine` quantitative infrastructure monorepo with preserved git commit history (October–November 2026).

## Why DuckPool?

Embedding DuckDB inside concurrent FastAPI / async Python backends frequently causes three production failures:
1. **Connection exhaustion & file-lock contention** when each request opens its own `duckdb.connect()`.
2. **ASGI event-loop stalls** when columnar scans execute synchronously on the event loop.
3. **Corrupted Parquet reads (`ArrowInvalid`)** when ETL writers overwrite files while readers scan them.

## Architecture

```mermaid
flowchart LR
    REQ["Concurrent FastAPI / Async Requests"] --> EX["AsyncDuckDBExecutor<br/>Bounded ThreadPoolExecutor"]
    EX --> POOL["DuckDBConnectionManager<br/>Thread-Safe Pool (max=8..10)"]
    POOL --> LH["LocalDisaggregatedLakehouse<br/>LSM Micro-Batch Parquet Tiers"]
    ETL["Streaming ETL Writers"] --> ATOM["AtomicParquetWriter<br/>.tmp → os.replace() + NTFS Retry"]
    ATOM --> LH
    ATOM --> MRK["MerkleProvenanceChain<br/>HMAC-SHA256 Tamper Ledger"]
    LH --> TMP["TemporalValidator<br/>1-Session Lag Leakage Guard"]
```

## Measured Benchmark Telemetry

<img src="docs/assets/duckpool_benchmark_chart.png" alt="DuckPool Concurrency & Integrity Benchmark" width="100%" />

Measured locally on **50,000-row Parquet scans** (`docs/assets/benchmark_results.json`):

| Concurrent Queries | Naive Per-Request (ms) | DuckPool Async Pooled (ms) | Measured Speedup | Active Handles After |
| :---: | :---: | :---: | :---: | :---: |
| 4 | 198.8 | 141.0 | **1.41×** | 0 |
| 8 | 394.0 | 146.5 | **2.69×** | 0 |
| 16 | 702.8 | 166.3 | **4.23×** | 0 |
| 24 | 1,090.0 | 181.1 | **6.02×** | 0 |
| **32** | **1,419.3** | **182.7** | **7.77×** | **0** |

* **Atomic Write/Read Stress Test:** 10 concurrent atomic writes + 24 simultaneous readers → **0 corrupt reads**.
* **Cryptographic Provenance Check:** `MerkleProvenanceChain.verify_chain_integrity()` → **PASS (5/5 blocks)**; single-field tampering immediately detected.
* **Unit & Concurrency Suite:** `pytest -v` → **10 / 10 passed**.

## Package Modules

| Module | Purpose |
| :--- | :--- |
| `duckpool.pool` | Thread-safe bounded `DuckDBConnectionManager` with health checks & pool metrics |
| `duckpool.executor` | `AsyncDuckDBExecutor` offloading blocking DuckDB/Pandas queries from the ASGI event loop |
| `duckpool.atomic_io` | `AtomicParquetWriter` using same-volume `.tmp → os.replace()` with Windows NTFS retry backoff |
| `duckpool.provenance` | `MerkleProvenanceChain` append-only HMAC-SHA256 tamper-evident ledger |
| `duckpool.temporal` | `validate_temporal_joins` lookahead-leakage & schema-drift assertions |
| `duckpool.lakehouse` | `LocalDisaggregatedLakehouse` micro-batched LSM Parquet flusher + DuckDB SQL over tiers |

## Quickstart

```bash
pip install -e ".[dev]"
pytest -v
python benchmarks/fastapi_concurrency.py
```

```python
from duckpool import connection_manager, AtomicParquetWriter, MerkleProvenanceChain

with connection_manager.acquire() as conn:
    rows = conn.execute("SELECT 42 AS answer").fetchall()
```

## Environment Variables
* `DUCKPOOL_MERKLE_KEY` — HMAC secret key for `MerkleProvenanceChain` (generates an ephemeral per-process 256-bit key if unset).
* `ASYNC_DUCKDB_MAX_WORKERS` — Worker threads for `AsyncDuckDBExecutor` (default: `4`).
