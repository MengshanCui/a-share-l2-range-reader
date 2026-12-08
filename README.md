# A-share L2 Range Reader

A small data-engineering component for extracting one instrument and date from a remote Parquet file using bounded HTTP byte ranges. The public repository contains **synthetic data generation only**. It includes no market records, dataset URLs, account login flow, or credentials.

![Implemented extraction flow](docs/architecture.png)

## Implemented

- Seekable `RawIOBase` input with a known file size, exact `206`/`Content-Range` validation, cumulative requested-body reservation budget, no redirects, no ambient credential/proxy lookup, and no retry/full-download fallback.
- PyArrow footer/row-group access with statistics-based instrument pruning, followed by exact row-level instrument and date checks.
- Schema-preserving Parquet output; empty matches and failed reads leave no partial result. Existing output files are never overwritten.
- A reproducible, generated Parquet fixture and a loopback-only mock Range HTTP server.

This isolates the reusable input/extraction implementation from a personal A-share Level-2 inspection prototype. It is a file reader, not a trained model, backtester, exchange connector, or trading strategy.

## Run the synthetic demo

Python 3.11+ is required.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m l2_range_reader.demo
python -m unittest discover -s tests -v
```

On Windows use `.venv\Scripts\activate` to activate the environment. To retain the synthetic filtered output in a fresh path:

```bash
python -m l2_range_reader.demo --output demo-output/filtered.parquet
```

The demo generates all bytes in a temporary directory and binds a temporary HTTP service to `127.0.0.1`. It never requests external or gated data. An environment that prohibits local port binding must allow this loopback fixture to run.

Without installing the package, use `PYTHONPATH=src python -m l2_range_reader.demo` after installing the declared dependencies.

## Recorded verification

On 2026-12-08, **14 tests passed** on Python 3.13.0, PyArrow 26.0.1, and requests 2.34.2. The executed synthetic demo produced:

- 802,911-byte source; 131,649 response-body bytes read in 8 Range requests.
- 1 row group scanned, 11 skipped, and 300 output rows independently checked for both selectors.

The machine-readable result is [docs/demo-result.json](docs/demo-result.json). These numbers describe one deliberately grouped synthetic fixture, not a performance guarantee for market files.

Tests cover exact bytes/seek/readinto, pre-request budget enforcement, refused ranges, invalid range metadata, denied and truncated responses, required schema, row-group pruning, exact output rows, empty-result cleanup, and preserving existing output.

## Library use and limits

```python
from l2_range_reader import RangeReader, extract

# `url` and `known_size` must refer to a file you may read.
with RangeReader(url, known_size, budget=16 * 1024 * 1024) as source:
    counters = extract(source, "new-result.parquet", day=20240102, symbol="000003.SZ")
```

The schema requires `wind_code`, integer `date` (YYYYMMDD), and `time`; other columns are retained. Symbols use six digits plus `.SH`, `.SZ`, or `.BJ`, matching the original inspection interface. Original price units and timestamp encoding are not converted or interpreted.

Row-group statistics can only prune groups whose bounds exclude the selected symbol; poorly grouped or small files may require most or all bytes. Each requested range reserves its full length before I/O, including failed requests. `budget_used` records reservations; `transferred` records body bytes successfully returned by the transport. This bounds requested byte ranges, not HTTP headers, transport overhead, or bytes an uncooperative server sends before a rejected response is closed. PyArrow may read overlapping ranges. The file size must be known and the server must honor exact byte ranges; file revision pinning, authorization, retries, and dataset discovery are intentionally the caller's responsibility. Atomic publication uses a same-directory hard link and requires a filesystem supporting it.

## Source and licensing

See [SOURCE_NOTICE.md](SOURCE_NOTICE.md). No repository-wide license has been assigned to original contributions. Third-party dependencies retain their own licenses.
