"""Bounded seeking HTTP input adapted from a personal Parquet inspection tool."""
import io
import os
from urllib.parse import urlsplit

import requests


class RangeReader(io.RawIOBase):
    """Read exact byte ranges with a cumulative requested-body reservation cap.

    The caller supplies the known file size. There is deliberately no dataset
    discovery, authentication, download fallback, or retry loop in this package.
    """

    def __init__(self, url, size, *, budget, session=None):
        super().__init__()
        self._owns_session = False
        parts = urlsplit(url)
        if parts.scheme not in {"http", "https"} or not parts.hostname or parts.username or parts.password:
            raise ValueError("An HTTP(S) URL without embedded credentials is required")
        if type(size) is not int or size < 8 or type(budget) is not int or budget < 0:
            raise ValueError("A known size >= 8 bytes and nonnegative byte budget are required")
        self.url, self.size, self.budget = url, size, budget
        self.position = self.transferred = self.requests = 0
        self.budget_used = 0
        self.session = session or requests.Session()
        self._owns_session = session is None
        if self._owns_session:
            # The public demo must not load .netrc credentials or environment proxies.
            self.session.trust_env = False

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=os.SEEK_SET):
        self._checkClosed()
        bases = {os.SEEK_SET: 0, os.SEEK_CUR: self.position, os.SEEK_END: self.size}
        if whence not in bases or not isinstance(offset, int) or bases[whence] + offset < 0:
            raise ValueError("Invalid file offset or seek origin")
        self.position = bases[whence] + offset
        return self.position

    def read(self, length=-1):
        self._checkClosed()
        if length is not None and not isinstance(length, int):
            raise TypeError("Read length must be an integer or None")
        remaining = max(0, self.size - self.position)
        count = remaining if length is None or length < 0 else min(remaining, length)
        if not count:
            return b""
        if self.budget_used + count > self.budget:
            raise ValueError("Cumulative byte budget would be exceeded")
        start, end = self.position, self.position + count - 1
        # Reserve before I/O: even a failed request may consume response bytes.
        self.budget_used += count
        self.requests += 1
        headers = {"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"}
        with self.session.get(self.url, headers=headers, stream=True,
                              timeout=(5, 30), allow_redirects=False) as response:
            if response.status_code in {401, 403}:
                raise PermissionError(f"Read denied (HTTP {response.status_code})")
            expected = f"bytes {start}-{end}/{self.size}"
            if response.status_code != 206 or response.headers.get("Content-Range") != expected:
                raise OSError("Server did not return the exact requested byte range")
            if response.headers.get("Content-Encoding", "identity").lower() != "identity":
                raise OSError("Encoded responses are unsupported")
            block = response.raw.read(count)
            self.transferred += len(block)
            if len(block) != count:
                raise OSError("Truncated range response")
        self.position = end + 1
        return block

    def readinto(self, buffer):
        block = self.read(len(buffer))
        buffer[:len(block)] = block
        return len(block)

    def close(self):
        if not self.closed and self._owns_session:
            self.session.close()
        super().close()
