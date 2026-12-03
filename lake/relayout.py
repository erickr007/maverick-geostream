"""Rewrite the generator's pings into the lake benchmark layouts.

    python -m lake.relayout --src ./output/pings --dst /data/layouts --layouts a b c d
    python -m lake.relayout --src ./output/pings --dst /data/layouts --small-files 2026-01-03

Layouts (same rows, same columns, only the physical arrangement differs):

    a  dt=YYYY-MM-DD/                 rows shuffled            ~128 MB files   baseline: partition pruning only
    b  dt=YYYY-MM-DD/                 sorted tenant,device,ts  ~128 MB files   + row-group min/max pruning
    c  dt=YYYY-MM-DD/hour=H/          sorted tenant,device,ts  one file/hour   + finer time partitions
    d  dt=YYYY-MM-DD/h3_r4=<cell>/    sorted tenant,device,ts  one file/cell   + spatial partitions

Small files: one day of layout b rewritten as ~1 MB files with small row groups (the shape a streaming
writer leaves behind), plus the same day at the size targets in SIZE_SWEEP for the size sweep.

Each day is processed on its own so DuckDB sorts ~143M rows at a time, spilling to disk if needed.
Partition directories are named `dt=` rather than `date=` because DATE is a reserved word in Athena.
"""
from __future__ import annotations

import argparse
import glob
import os
import time

import duckdb

COLUMNS = "ping_id, device_id, tenant_id, ts, lat, lng, accuracy_m, speed_mps, platform, sdk_version, is_spoofed"
SORT = "tenant_id, device_id, ts"
H3_RES = 4  # ~1,770 km² cells: a metro spans a handful, so partitions stay large enough to be useful
SIZE_SWEEP = {"1mb": ("1MB", 25_000), "16mb": ("16MB", 100_000), "128mb": ("128MB", 100_000), "512mb": ("512MB", 100_000)}


def connect(memory_limit: str, temp_dir: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    os.makedirs(temp_dir, exist_ok=True)
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute(f"SET temp_directory = '{temp_dir}'")
    con.execute("SET preserve_insertion_order = true")  # keep ORDER BY order inside each written file
    try:  # fast path: the H3 community extension (needs internet access to extensions.duckdb.org)
        con.execute("INSTALL h3 FROM community")
        con.execute("LOAD h3")
        con.execute(f"CREATE MACRO h3_cell(la, ln) AS h3_h3_to_string(h3_latlng_to_cell(la, ln, {H3_RES}))")
        print("h3: DuckDB extension")
    except Exception:  # fallback: Python UDF (slower, ~3-4 min per 143M-row day)
        import h3
        con.create_function("h3_cell", lambda la, ln: h3.latlng_to_cell(la, ln, H3_RES),
                            ["DOUBLE", "DOUBLE"], "VARCHAR")
        print("h3: Python UDF fallback")
    return con


def days(con, src: str) -> list[str]:
    rows = con.execute(f"SELECT DISTINCT date FROM read_parquet('{src}', hive_partitioning = true) ORDER BY 1").fetchall()
    return [str(r[0]) for r in rows]


def copy(con, select: str, dest: str, *, file_size: str = "128MB", row_group: int = 100_000) -> None:
    """Write one sorted query result as Parquet files of about `file_size` into directory `dest`."""
    os.makedirs(os.path.dirname(dest.rstrip("/")), exist_ok=True)
    con.execute(f"COPY ({select}) TO '{dest}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {row_group}, "
                f"FILE_SIZE_BYTES '{file_size}', OVERWRITE_OR_IGNORE)")


def copy_partitioned(con, table: str, column: str, dest: str) -> None:
    """One sorted write per partition value. (DuckDB's PARTITION_BY does not keep ORDER BY order inside
    files, and the sort order is the whole point of layouts c and d.)"""
    values = [r[0] for r in con.execute(f"SELECT DISTINCT {column} FROM {table} ORDER BY 1").fetchall()]
    for value in values:
        literal = f"'{value}'" if isinstance(value, str) else str(value)
        copy(con, f"SELECT {COLUMNS} FROM {table} WHERE {column} = {literal} ORDER BY {SORT}",
             f"{dest}/{column}={value}")


def relayout(con, src: str, dst: str, layouts: list[str]) -> None:
    for day in days(con, src):
        t0 = time.perf_counter()
        extra = ", h3_cell(lat, lng) AS h3_r4" if "d" in layouts else ""
        con.execute(f"CREATE OR REPLACE TEMP TABLE day AS SELECT {COLUMNS}, hour(ts AT TIME ZONE 'UTC') AS hour{extra} "
                    f"FROM read_parquet('{src}', hive_partitioning = true) WHERE date = DATE '{day}'")
        print(f"load dt={day}: {time.perf_counter() - t0:6.1f}s", flush=True)
        for layout in layouts:
            t0 = time.perf_counter()
            out = f"{dst}/{layout}/dt={day}"
            if layout == "a":  # deterministic shuffle: same rows, no useful order inside files
                copy(con, f"SELECT {COLUMNS} FROM day ORDER BY hash(ping_id)", out)
            elif layout == "b":
                copy(con, f"SELECT {COLUMNS} FROM day ORDER BY {SORT}", out)
            elif layout == "c":
                copy_partitioned(con, "day", "hour", out)
            elif layout == "d":
                copy_partitioned(con, "day", "h3_r4", out)
            else:
                raise ValueError(f"unknown layout {layout!r}")
            print(f"{layout} dt={day}: {time.perf_counter() - t0:6.1f}s", flush=True)
        con.execute("DROP TABLE day")


def small_files(con, src: str, dst: str, day: str) -> None:
    con.execute(f"CREATE OR REPLACE TEMP TABLE day AS SELECT {COLUMNS} "
                f"FROM read_parquet('{src}', hive_partitioning = true) WHERE date = DATE '{day}'")
    for name, (size, row_group) in SIZE_SWEEP.items():
        t0 = time.perf_counter()
        copy(con, f"SELECT {COLUMNS} FROM day ORDER BY {SORT}", f"{dst}/files_{name}/dt={day}",
             file_size=size, row_group=row_group)
        print(f"files_{name} dt={day}: {time.perf_counter() - t0:6.1f}s", flush=True)
    con.execute("DROP TABLE day")


def report(dst: str) -> None:
    for layout in sorted(os.listdir(dst)):
        files = glob.glob(f"{dst}/{layout}/**/*.parquet", recursive=True)
        if not files:
            continue
        sizes = [os.path.getsize(f) for f in files]
        print(f"{layout:12s} files={len(files):6d}  total={sum(sizes) / 1e9:7.2f} GB  "
              f"avg={sum(sizes) / len(sizes) / 1e6:8.2f} MB  min={min(sizes) / 1e6:8.2f} MB  max={max(sizes) / 1e6:8.2f} MB")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--src", default="./output/pings", help="generator output (date=.../shard=....parquet)")
    p.add_argument("--dst", default="/data/layouts")
    p.add_argument("--layouts", nargs="*", default=[])
    p.add_argument("--small-files", metavar="YYYY-MM-DD", default=None, help="write the file-size sweep for one day")
    p.add_argument("--memory-limit", default="24GB")
    p.add_argument("--temp-dir", default="/data/duckdb_tmp")
    args = p.parse_args()

    src = f"{args.src.rstrip('/')}/date=*/shard=*.parquet"
    con = connect(args.memory_limit, args.temp_dir)
    if args.layouts:
        relayout(con, src, args.dst, args.layouts)
    if args.small_files:
        small_files(con, src, args.dst, args.small_files)
    report(args.dst)


if __name__ == "__main__":
    main()
