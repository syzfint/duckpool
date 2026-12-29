"""DuckPool — High-concurrency DuckDB connection pool, async executor, atomic Parquet I/O, and cryptographic provenance."""

from .atomic_io import AtomicParquetWriter
from .executor import AsyncDuckDBExecutor
from .lakehouse import LocalDisaggregatedLakehouse
from .pool import DuckDBConnectionManager, connection_manager
from .provenance import GENESIS_HASH, MerkleProvenanceChain
from .temporal import (
    ColumnMismatchError,
    TemporalContaminationError,
    validate_temporal_joins,
)

__all__ = [
    "DuckDBConnectionManager",
    "connection_manager",
    "AsyncDuckDBExecutor",
    "AtomicParquetWriter",
    "MerkleProvenanceChain",
    "GENESIS_HASH",
    "TemporalContaminationError",
    "ColumnMismatchError",
    "validate_temporal_joins",
    "LocalDisaggregatedLakehouse",
]
