# TickSlice

**Read one stock and one trading date from a remote Parquet file—without automatically downloading the entire file.**

TickSlice is a Python data-access component for inspecting A-share Level-2 data. Given a file URL, its known size, a stock symbol, and a date, it reads selected HTTP byte ranges, skips irrelevant Parquet row groups, and writes the matching records to a new Parquet file.

You may need records for `000003.SZ` on `2024-01-02`, while the source contains many instruments. TickSlice combines a seekable remote reader with Parquet metadata to avoid reading unrelated portions of a well-grouped file.

This public release contains the reusable reader and a fully generated example dataset served on localhost. It is extracted from a larger personal market-data inspection prototype; real market records and provider connections are outside this release.

## The bundled example

The committed synthetic demonstration selects one stock and date from a file containing 12 row groups:

| Measurement | Recorded result |
| --- | ---: |
| Source file size | 802,911 bytes |
| Response-body bytes read | 131,649 bytes |
| Share of source size read | About 16.4% |
| HTTP Range requests | 8 |
| Row groups scanned | 1 of 12 |
| Row groups skipped | 11 |
| Matching output records | 300 |

Every output record is checked against both the requested symbol and date. These figures come from [docs/demo-result.json](docs/demo-result.json) and describe the deliberately grouped synthetic fixture. Actual byte savings depend on file layout, row-group statistics, and the reader's requests; this is not a market-file benchmark.

## How it works

![Implemented selective extraction flow](docs/architecture.png)

1. **Expose remote bytes as a seekable file.** `RangeReader` implements Python's `RawIOBase` interface, allowing PyArrow to seek through the source using HTTP Range requests.
2. **Inspect Parquet metadata.** The extractor reads the footer and uses the `wind_code` statistics to skip row groups whose bounds exclude the requested symbol.
3. **Check candidate records.** Candidate groups receive an instrument check, followed by exact row-level filtering for both symbol and date. Date filtering happens here; it is not a date-statistics pruning stage.
4. **Publish a complete output.** Matching rows retain the source schema. A temporary file is published only after extraction succeeds, and an existing destination is never overwritten.

## Engineering choices

| Choice | Why it matters |
| --- | --- |
| Reserve each range's full requested length before I/O | A caller can limit cumulative requested response-body bytes, including failed requests. |
| Require HTTP `206` and an exact `Content-Range` | Reject responses that ignore or misstate the requested byte range. |
| Prune by row-group statistics, then filter exact rows | Metadata reduces unnecessary work while exact filtering determines the output. |
| Preserve the original schema | Downstream analysis receives the same fields and value encodings as the source. |
| Publish output without overwriting | Failed or empty reads leave no partial result, and existing results remain intact. |
| Generate the fixture and HTTP server locally | The public workflow can be inspected and reproduced without a market-data account. |

The reader exposes `requests`, `budget_used`, and `transferred` counters so extraction behavior is observable. It does not retry requests or fall back to a full-file download.

## Run the demo

Requires Python 3.11 or later. From a clone of this repository:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e .
python -m l2_range_reader.demo
python -m unittest discover -s tests -v
```

On Windows, activate the environment with `.venv\Scripts\activate`.

The demo generates a temporary Parquet file, starts an HTTP Range server on `127.0.0.1`, extracts the requested records, and prints a JSON summary. The example requires permission to bind a localhost port but does not contact an external data service.

To keep the filtered synthetic output, choose a fresh destination:

```bash
python -m l2_range_reader.demo --output demo-output/filtered.parquet
```

## Use the reader in another workflow

Supply a readable HTTP(S) file URL and its known size:

```python
from l2_range_reader import RangeReader, extract

# url and known_size are supplied by your data source.
with RangeReader(url, known_size, budget=16 * 1024 * 1024) as source:
    result = extract(
        source,
        "new-result.parquet",
        day=20240102,
        symbol="000003.SZ",
    )
    print(result)
    print(source.requests, source.budget_used, source.transferred)
```

The schema requires `wind_code`, an integer `date` in `YYYYMMDD` form, and `time`; additional columns are retained. The instrument selector accepts six digits followed by `.SH`, `.SZ`, or `.BJ`. Price units and timestamp encodings are preserved rather than converted.

The caller is responsible for the source URL, authorization if needed, known file size, and stability of the file across reads. The default transport does not load ambient proxy settings or credentials, follow redirects, or implement a provider login flow.

## Recorded verification

The committed [validation record](docs/validation.md), dated 2026-12-08, reports **14 passing tests** on Python 3.13.0, PyArrow 26.0.1, and requests 2.34.2.

The [tests](tests/test_reader.py) exercise seeking and exact bytes, pre-request budget checks, invalid or denied range responses, truncated transfers, required schema, row-group pruning, every selected output row, empty-result cleanup, and preservation of existing output. HTTP integration uses the generated localhost fixture.

## Operational limits

Byte savings depend on how instruments are distributed across row groups. Files with poor statistics or mixed instruments may require reading most or all of the source, and PyArrow may request overlapping ranges.

The budget counts reserved response-body lengths. `transferred` counts body bytes successfully returned by the transport. Neither counter is a guarantee on total network traffic: HTTP headers, transport overhead, and a noncompliant server's extra traffic are outside that accounting. Atomic output publication uses a same-directory hard link and requires a filesystem that supports it.

TickSlice provides selective file access. Exchange connectivity, trade interpretation, order-book reconstruction, and trading models belong in downstream components.

## Source and licensing

Start with [reader.py](src/l2_range_reader/reader.py) and [parquet.py](src/l2_range_reader/parquet.py) for the implementation. [SOURCE_NOTICE.md](SOURCE_NOTICE.md) explains its extraction from the author's A-share Level-2 inspection prototype. No repository-wide license has been assigned to the original contributions; PyArrow and requests retain their own licenses.
