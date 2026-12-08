# Source notice

Adapted from Mengshan Cui's local A-share Level-2 inspection prototype (`a_share_l2/l2.py`): the seeking HTTP Range input, row-group pruning, and exact instrument/date filtering. The export adds a standalone package, explicit synthetic fixture/server, fail-closed tests, atomic non-overwriting outputs, and a body-byte budget accounting for truncated responses.

No source dataset, catalog, gated repository identifier, account configuration, credentials, or downloaded Parquet files were copied. The mock service and synthetic records are newly generated for this public demonstration. PyArrow and requests are dependencies, not vendored code.
