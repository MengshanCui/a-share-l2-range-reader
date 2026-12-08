# Verification record — 2026-12-08

- `python -m unittest discover -s tests -v`: 14 tests passed.
- `python -m l2_range_reader.demo`: completed, with all output selectors asserted against 300 generated rows.
- Environment: Python 3.13.0; PyArrow 26.0.1; requests 2.34.2.
- The HTTP integration used only a temporary localhost server and generated Parquet bytes. No external data service, authentication flow, or authorized dataset was accessed.
- Machine-readable demonstration counters: `demo-result.json`.

An initial restricted execution could not bind localhost. Re-running the same fixture with local port binding permitted completed all tests. This is an environment requirement, not a skipped HTTP integration test.
