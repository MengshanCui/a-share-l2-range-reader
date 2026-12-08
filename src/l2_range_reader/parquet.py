"""Parquet row-group pruning followed by exact instrument/date filtering."""
from contextlib import contextmanager
from pathlib import Path
import os
import re
import tempfile

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


@contextmanager
def atomic_output(target):
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        raise FileExistsError(target)
    descriptor, name = tempfile.mkstemp(prefix='.part-', suffix='.parquet', dir=target.parent)
    os.close(descriptor)
    temporary = Path(name)
    try:
        yield temporary
        # Hard link creates the destination exclusively; an existing file is never replaced.
        os.link(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def extract(source, target, *, day, symbol):
    """Extract matching rows and return counters; no source records are bundled."""
    if not re.fullmatch(r'\d{8}', str(day)):
        raise ValueError('day must be YYYYMMDD')
    if not re.fullmatch(r'\d{6}\.(SH|SZ|BJ)', symbol.upper()):
        raise ValueError('symbol must be six digits plus .SH, .SZ or .BJ')
    parquet = pq.ParquetFile(source, pre_buffer=False)
    schema = parquet.schema_arrow
    for field in ('wind_code', 'date', 'time'):
        if field not in schema.names:
            raise ValueError(f'Missing required field: {field}')
    codes = [symbol.upper(), symbol.lower()]
    index = parquet.schema.names.index('wind_code')
    rows = scanned = skipped = 0
    with atomic_output(target) as temporary:
        with pq.ParquetWriter(temporary, schema, compression='zstd') as writer:
            for group in range(parquet.num_row_groups):
                stats = parquet.metadata.row_group(group).column(index).statistics
                if stats and stats.has_min_max and not any(stats.min <= code <= stats.max for code in codes):
                    skipped += 1
                    continue
                column = parquet.read_row_group(group, columns=['wind_code'], use_threads=False).column(0)
                if not pc.any(pc.is_in(column, value_set=pa.array(codes, type=column.type))).as_py():
                    skipped += 1
                    continue
                scanned += 1
                for batch in parquet.iter_batches(row_groups=[group], batch_size=65536, use_threads=False):
                    values = batch.column('wind_code')
                    keep = pc.and_(pc.is_in(values, value_set=pa.array(codes, type=values.type)),
                                   pc.equal(batch.column('date'), int(day)))
                    filtered = batch.filter(keep)
                    if filtered.num_rows:
                        writer.write_batch(filtered)
                        rows += filtered.num_rows
        if not rows:
            raise ValueError('No rows match the instrument and date')
    return {'rows': rows, 'row_groups_scanned': scanned, 'row_groups_skipped': skipped,
            'row_groups_total': parquet.num_row_groups}
