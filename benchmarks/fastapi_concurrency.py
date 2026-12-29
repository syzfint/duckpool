"""
FastAPI + DuckPool Concurrency Benchmark
========================================
Compares pooled (`DuckDBConnectionManager` + `AsyncDuckDBExecutor`) concurrent
queries and atomic Parquet commits against naive per-request connections.

Run:
    uv run --with fastapi --with httpx --with duckdb --with pandas --with pyarrow \
        python benchmarks/fastapi_concurrency.py
"""

from __future__ import annotations

import asyncio
import tempfile
import time
from pathlib import Path

import duckdb
import pandas as pd

from duckpool import (
    AsyncDuckDBExecutor,
    AtomicParquetWriter,
    DuckDBConnectionManager,
)


def _seed_parquet(path: Path, rows: int = 50_000) -> None:
    df = pd.DataFrame(
        {
            "symbol": [f"SYM{i % 25}" for i in range(rows)],
            "price": [100.0 + (i % 500) * 0.25 for i in range(rows)],
            "volume": [100 + (i % 1000) for i in range(rows)],
        }
    )
    AtomicParquetWriter(path).write(df)


async def run_benchmark(concurrency: int = 24) -> None:
    with tempfile.TemporaryDirectory(prefix="duckpool_bench_") as tmp:
        parquet_file = Path(tmp) / "ticks.parquet"
        _seed_parquet(parquet_file)
        pq_sql = str(parquet_file).replace("\\", "/")
        query = (
            f"SELECT symbol, COUNT(*) AS n, AVG(price) AS avg_px "
            f"FROM read_parquet('{pq_sql}') GROUP BY symbol ORDER BY avg_px DESC LIMIT 5"
        )

        # 1. Naive unpooled connections
        t0 = time.perf_counter()
        naive_errors = 0
        for _ in range(concurrency):
            try:
                conn = duckdb.connect(":memory:")
                conn.execute(query).fetchall()
                conn.close()
            except Exception:
                naive_errors += 1
        naive_ms = (time.perf_counter() - t0) * 1000

        # 2. Pooled AsyncDuckDBExecutor
        pool = DuckDBConnectionManager(max_connections=8)
        executor = AsyncDuckDBExecutor(max_workers=4)

        async def _one_query() -> int:
            def _work() -> int:
                with pool.acquire() as conn:
                    return len(conn.execute(query).fetchall())

            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(executor._executor, _work)

        t1 = time.perf_counter()
        counts = await asyncio.gather(*[_one_query() for _ in range(concurrency)])
        pooled_ms = (time.perf_counter() - t1) * 1000
        metrics = pool.get_metrics()
        pool.close_all()
        executor.shutdown()

        print(f"=== DuckPool Concurrency Benchmark ({concurrency} concurrent queries, 50k rows) ===")
        print(f"Naive per-request sequential : {naive_ms:7.1f} ms (errors={naive_errors})")
        print(
            f"DuckPool async pooled        : {pooled_ms:7.1f} ms "
            f"(results={len(counts)}, max_pool={metrics['max_connections']}, "
            f"active_after={metrics['active_connections']})"
        )


if __name__ == "__main__":
    asyncio.run(run_benchmark())
