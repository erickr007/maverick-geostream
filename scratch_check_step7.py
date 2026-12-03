import dataclasses
import os
import shutil

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from models.devicebatch import read_devices
from models.shardspec import load_plan
from services.generator.pings import generate_block_day
from services.generator.schema import PING_SCHEMA
from services.generator.shard import generate_shard, partition_path

OUT = "output/scratch_step7/pings"
shutil.rmtree(os.path.dirname(OUT), ignore_errors=True)
specs = [dataclasses.replace(s, out_dir=OUT) for s in load_plan("output/plan/shard_plan.parquet")[:2]]
spec = specs[0]
path = partition_path(OUT, spec.shard_id, spec.start_ms)
assert path.endswith("date=2026-01-01/shard=0000.parquet"), path

# A crash left a half-written temp file behind; the next run must not trust it.
os.makedirs(os.path.dirname(path), exist_ok=True)
with open(path + ".tmp", "wb") as f:
    f.write(b"partial garbage")

result = generate_shard(spec)
print(result)
assert result["files_written"] == spec.n_days and result["files_skipped"] == 0
assert os.path.exists(path) and not os.path.exists(path + ".tmp"), "tmp must be renamed into place"

written = pq.read_table(path)
assert written.schema.equals(PING_SCHEMA, check_metadata=False), written.schema
assert written.num_rows == result["rows"]

devices = read_devices(spec.plan_dir, spec.first_device, spec.last_device)
expected = pa.concat_tables(
    generate_block_day(devices, b, spec.block_size, 0, spec.seed, spec.start_ms)
    for b in range(spec.first_block, spec.last_block + 1))
assert written.equals(expected), "file must hold exactly the shard's block tables, in block order"

meta = pq.ParquetFile(path).metadata
dev_col = PING_SCHEMA.get_field_index("device_id")
ranges = [(meta.row_group(g).column(dev_col).statistics.min, meta.row_group(g).column(dev_col).statistics.max)
          for g in range(meta.num_row_groups)]
sizes = [meta.row_group(g).num_rows for g in range(meta.num_row_groups)]
assert all(n == 100_000 for n in sizes[:-1]) and 0 < sizes[-1] <= 100_000, f"full row groups: {sizes}"
assert all(lo <= hi for lo, hi in ranges)
assert all(ranges[g][1] <= ranges[g + 1][0] for g in range(len(ranges) - 1)), "row groups sorted by device_id"
codec = meta.row_group(0).column(0).compression
print(f"row_groups={sizes} codec={codec} size={os.path.getsize(path) / 1e6:.1f} MB "
      f"bytes/ping={os.path.getsize(path) / written.num_rows:.1f}")

mtime = os.path.getmtime(path)
again = generate_shard(spec)
assert again["files_skipped"] == spec.n_days and again["files_written"] == 0, "rerun must skip finished files"
assert os.path.getmtime(path) == mtime, "rerun must not rewrite finished files"

os.remove(path)
generate_shard(spec)
assert pq.read_table(path).equals(written), "regenerating gives the same data"

generate_shard(specs[1])
dataset = ds.dataset(OUT, format="parquet", partitioning="hive")
assert "date" in dataset.schema.names, "hive partition column discovered from the directory name"
one_device = dataset.to_table(filter=ds.field("device_id") == written["device_id"][0].as_py())
print(f"hive dataset rows={dataset.count_rows():,} one_device_rows={one_device.num_rows}")

shutil.rmtree(os.path.dirname(OUT))
print("ok")
