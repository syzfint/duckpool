# Contributing

1. Fork the repository and create a feature branch from `main`.
2. Install dev dependencies (`pip install -e ".[dev]"`) and verify `pytest -v` passes with zero regressions.
3. All new storage or concurrency primitives must include `tmp_path`-isolated tests and benchmark coverage.
