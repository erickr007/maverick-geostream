"""Run `generate_shard` for every shard in the plan, across a pool of worker processes.

Workers are not shards: the plan fixes ~N shards; the pool runs them `workers` at a
time. The output depends only on the plan (seed, blocks, shards), never on the
number of workers or the order shards finish in, so 1 worker and 8 workers write
byte-identical files.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
import multiprocessing as mp
import os
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

from models.shardspec import ShardSpec, load_plan
from services.generator.shard import generate_shard

MAX_TASKS_PER_CHILD = 8  # recycle each worker after this many shards (bounds leaked memory)


def load_specs(out_dir: str | Path) -> list[ShardSpec]:
    """Load the shard plan and point its paths at this output root (so a plan can be moved)."""
    out = Path(out_dir)
    plan_file = out / "plan" / "shard_plan.parquet"
    if not plan_file.exists():
        raise FileNotFoundError(f"No plan at {plan_file}; run `python generator.py plan --out {out}` first")
    return [dataclasses.replace(s, plan_dir=str(out / "plan"), out_dir=str(out / "pings"))
            for s in load_plan(plan_file)]


def dataset_checksum(files: list[dict]) -> str:
    """One checksum for the whole dataset: sha256 over every file's path and sha256, in path order."""
    digest = hashlib.sha256()
    for f in sorted(files, key=lambda f: f["path"]):
        digest.update(f"{f['path']}:{f['sha256']}\n".encode())
    return digest.hexdigest()


def run_generate(out_dir: str | Path, workers: int = 1, *, progress: bool = True) -> dict:
    out = Path(out_dir)
    specs = load_specs(out)
    # Longest shards first, so a big shard never starts last and leaves the other workers idle.
    queue = sorted(specs, key=lambda s: (-s.expected_pings, s.shard_id))
    t0 = time.perf_counter()
    results, failures = [], []

    def record(result):
        results.append(result)
        if progress:
            print(f"  shard {result['shard_id']:04d}: {result['rows']:>10,} rows "
                  f"({result['files_written']} written, {result['files_skipped']} skipped) "
                  f"in {result['seconds']:.2f}s [pid {result['pid']}]  {len(results)}/{len(specs)}",
                  flush=True)

    if workers <= 1:
        for spec in queue:  # same function, same order of blocks: identical output to the pool
            record(generate_shard(spec))
    else:
        # spawn: a fresh interpreter per worker (macOS default; avoids forking a parent's threads/locks).
        # Workers must import generate_shard by module path, so it lives at module top level.
        ctx = mp.get_context("spawn")
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx,
                                 max_tasks_per_child=MAX_TASKS_PER_CHILD) as pool:
            futures = {pool.submit(generate_shard, spec): spec for spec in queue}
            for future in as_completed(futures):
                spec = futures[future]
                try:
                    record(future.result())
                except Exception as exc:  # one bad shard must not lose the others' work
                    failures.append({"shard_id": spec.shard_id, "error": repr(exc)})
                    if progress:
                        print(f"  shard {spec.shard_id:04d}: FAILED {exc!r}", flush=True)

    seconds = time.perf_counter() - t0
    results.sort(key=lambda r: r["shard_id"])
    files = [f for r in results for f in r["files"]]
    rows = sum(r["rows"] for r in results)
    manifest = {
        "seed": specs[0].seed,
        "shards": len(specs),
        "shards_ok": len(results),
        "failures": failures,
        "rows": rows,
        "bytes": sum(f["bytes"] for f in files),
        "files": files,
        "checksum": dataset_checksum(files) if not failures else None,
        "run": {"workers": workers, "seconds": round(seconds, 2),
                "rows_per_second": int(rows / seconds) if seconds else None},
    }
    tmp = out / "run_manifest.json.tmp"
    tmp.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    os.replace(tmp, out / "run_manifest.json")
    return manifest
