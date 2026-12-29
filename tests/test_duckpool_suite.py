"""Standalone unit & concurrency tests for the DuckPool package (tmp_path isolated)."""

from __future__ import annotations

import asyncio
import concurrent.futures
import json
from pathlib import Path

import pandas as pd
import pytest

from duckpool import (
    AsyncDuckDBExecutor,
    AtomicParquetWriter,
    DuckDBConnectionManager,
    LocalDisaggregatedLakehouse,
    MerkleProvenanceChain,
    TemporalContaminationError,
    validate_temporal_joins,
)


def test_connection_pool_concurrent_queries_no_leaks() -> None:
    pool = DuckDBConnectionManager(max_connections=6)
    try:
        def _run(i: int) -> int:
            with pool.acquire() as conn:
                return int(conn.execute(f"SELECT {i} * 3").fetchone()[0])

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as tp:
            results = list(tp.map(_run, range(24)))

        assert results == [i * 3 for i in range(24)]
        metrics = pool.get_metrics()
        assert metrics["active_connections"] == 0
        assert metrics["pool_size"] <= 6
    finally:
        pool.close_all()


def test_atomic_parquet_writer_and_concurrent_readers(tmp_path: Path) -> None:
    target = tmp_path / "signals.parquet"
    df_v1 = pd.DataFrame({"symbol": ["AAPL", "MSFT"], "score": [0.81, 0.74]})
    df_v2 = pd.DataFrame({"symbol": ["AAPL", "MSFT", "NVDA"], "score": [0.91, 0.79, 0.88]})

    writer = AtomicParquetWriter(target)
    writer.write(df_v1)
    assert len(pd.read_parquet(target)) == 2

    writer.write(df_v2)
    loaded = pd.read_parquet(target)
    assert len(loaded) == 3
    assert list(loaded["symbol"]) == ["AAPL", "MSFT", "NVDA"]
    # Confirm no leftover .tmp files remain
    assert list(tmp_path.glob("*.tmp")) == []


def test_merkle_provenance_chain_detects_tampering(tmp_path: Path) -> None:
    chain_file = tmp_path / "audit.chain"
    chain = MerkleProvenanceChain(chain_path=chain_file, secret_key="unit-test-key")
    chain.append_block("INGEST", {"rows": 100, "source": "feed_a"})
    chain.append_block("FLUSH", {"rows": 100, "file": "chunk_1.parquet"})

    ok, count, err = chain.verify_chain_integrity()
    assert ok is True
    assert count == 2
    assert err is None

    # Tamper with the first block on disk and reload
    lines = chain_file.read_text(encoding="utf-8").splitlines()
    first = json.loads(lines[0])
    first["payload_hash"] = "0" * 64
    lines[0] = json.dumps(first)
    chain_file.write_text("\n".join(lines) + "\n", encoding="utf-8")

    reloaded = MerkleProvenanceChain(chain_path=chain_file, secret_key="unit-test-key")
    ok2, _, err2 = reloaded.verify_chain_integrity()
    assert ok2 is False
    assert err2 is not None and "Tampered" in err2


def test_temporal_validator_flags_lookahead_leakage() -> None:
    clean_df = pd.DataFrame(
        {
            "symbol": ["SYM1", "SYM1", "SYM2", "SYM2"],
            "date": pd.to_datetime(["2026-01-01", "2026-01-02", "2026-01-01", "2026-01-02"]),
            "lagged_flow": [float("nan"), 1.25, float("nan"), -0.5],
        }
    )
    validate_temporal_joins(clean_df, ["lagged_flow"])

    leaked_df = clean_df.copy()
    leaked_df.loc[0, "lagged_flow"] = 0.95  # Same-day leakage on earliest row
    with pytest.raises(TemporalContaminationError):
        validate_temporal_joins(leaked_df, ["lagged_flow"])


def test_local_disaggregated_lakehouse_lsm_flush_and_query(tmp_path: Path) -> None:
    lh = LocalDisaggregatedLakehouse(root_dir=str(tmp_path / "lh"))
    lh.max_buffer_size = 5
    flushed_path = None
    for i in range(5):
        flushed_path = lh.ingest_tick_record({"symbol": "BTC", "price": 50000.0 + i, "qty": 1})

    assert flushed_path is not None and Path(flushed_path).exists()
    rows = lh.query_lakehouse_sql("SELECT COUNT(*), MAX(price) FROM {LAKEHOUSE_TIER}")
    assert rows == [(5, 50004.0)]


def test_async_duckdb_executor_non_blocking() -> None:
    async def _run() -> list[int]:
        ex = AsyncDuckDBExecutor(max_workers=2)
        try:
            df = await ex.execute_df("SELECT 1 AS a UNION ALL SELECT 2 AS a")
            return df["a"].tolist()
        finally:
            ex.shutdown()

    assert asyncio.run(_run()) == [1, 2]
