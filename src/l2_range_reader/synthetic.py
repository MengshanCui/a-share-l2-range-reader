"""Explicitly artificial Parquet fixture and loopback-only HTTP Range service."""
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import random
import re
import threading

import pyarrow as pa
import pyarrow.parquet as pq


def make_fixture(path, groups=12, rows_per_group=600):
    rng = random.Random(42)
    rows = []
    for group in range(groups):
        for index in range(rows_per_group):
            rows.append({'wind_code': f'{group:06d}.SZ',
                         'date': 20240102 if index % 2 == 0 else 20240103,
                         'time': 93000000 + index,
                         'price': 100000 + group * 100 + index,
                         'volume': 100 + index,
                         'synthetic_payload': rng.randbytes(96)})
    pq.write_table(pa.Table.from_pylist(rows), path, row_group_size=rows_per_group,
                   compression='zstd', write_statistics=True)
    return Path(path)


@contextmanager
def range_server(payload, *, mode='exact'):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            match = re.fullmatch(r'bytes=(\d+)-(\d+)', self.headers.get('Range', ''))
            if self.path != '/synthetic.parquet' or not match:
                self.send_error(400)
                return
            start, end = map(int, match.groups())
            if not 0 <= start <= end < len(payload):
                self.send_error(416)
                return
            requests.append((start, end))
            if mode == 'denied':
                self.send_error(403)
                return
            if mode == 'ignore-range':
                self.send_response(200)
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            block = payload[start:end + 1]
            if mode == 'truncated':
                block = block[:-1]
            self.send_response(206)
            self.send_header('Content-Length', str(len(block)))
            self.send_header('Content-Range', f'bytes {start}-{end}/{len(payload) + (1 if mode == "wrong-range" else 0)}')
            self.end_headers()
            self.wfile.write(block)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}/synthetic.parquet', requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
