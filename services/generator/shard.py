"""Write one shard's pings to disk: one Parquet file per simulated day.

    <out>/pings/date=YYYY-MM-DD/shard=NNNN.parquet

`generate_shard(spec)` is the unit of work the process pool hands to a worker.
It is safe to rerun: finished files are skipped, and a file only appears at its
final path once it is complete (written to `.tmp`, then renamed).
"""
from __future__ import annotations

import hashlib
import os
import time
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from models.devicebatch import read_devices
from services.generator.constants import DAY_MS
from services.generator.pings import generate_block_day
from services.generator.schema import PING_SCHEMA

ROW_GROUP_SIZE = 100_000
COMPRESSION = "zstd"


def partition_path(out_dir: str, shard_id: int, day_start_ms: int) -> str:
    """<out_dir>/date=YYYY-MM-DD/shard=NNNN.parquet for this shard-day (date from simulated time, UTC)."""
    date = datetime.fromtimestamp(day_start_ms / 1000, tz=timezone.utc).date().isoformat()
    return os.path.join(out_dir, f"date={date}", f"shard={shard_id:04d}.parquet")


def file_sha256(path: str, chunk_bytes: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_bytes), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_day(path: str, devices, spec, day: int) -> int:
    """Stream the shard's blocks for one day into `path`, in full row groups. Returns rows written."""
    tmp = path + ".tmp"
    rows = 0
    with pq.ParquetWriter(tmp, PING_SCHEMA, compression=COMPRESSION) as writer:
        pending = PING_SCHEMA.empty_table()
        for block_id in range(spec.first_block, spec.last_block + 1):  # last_block is inclusive
            table = generate_block_day(devices, block_id, spec.block_size, day, spec.seed, spec.start_ms)
            rows += table.num_rows
            pending = pa.concat_tables([pending, table])
            while pending.num_rows >= ROW_GROUP_SIZE:
                writer.write_table(pending.slice(0, ROW_GROUP_SIZE))
                pending = pending.slice(ROW_GROUP_SIZE)
        if pending.num_rows:
            writer.write_table(pending)
    os.replace(tmp, path)  # atomic on one filesystem: readers never see a partial file
    return rows


def generate_shard(spec) -> dict:
    """Write every day of one shard. Returns a small, picklable summary (never the data)."""
    t0 = time.perf_counter()
    devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)  # once per shard
    files = []
    written = skipped = 0
    for day in range(spec.n_days):
        path = partition_path(spec.out_dir, spec.shard_id, spec.start_ms + day * DAY_MS)
        if os.path.exists(path):
            if os.path.exists(path + ".tmp"):
                os.remove(path + ".tmp")  # leftover from a crashed earlier attempt
            rows = pq.ParquetFile(path).metadata.num_rows
            skipped += 1
        else:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            rows = _write_day(path, devices, spec, day)
            written += 1
        files.append({
            "path": os.path.relpath(path, spec.out_dir),
            "rows": rows,
            "bytes": os.path.getsize(path),
            "sha256": file_sha256(path),
        })
    return {
        "shard_id": spec.shard_id,
        "rows": sum(f["rows"] for f in files),
        "files_written": written,
        "files_skipped": skipped,
        "files": files,
        "seconds": round(time.perf_counter() - t0, 3),
        "pid": os.getpid(),
    }
