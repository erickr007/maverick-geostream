"""End-to-end tests for generate + verify. Run with: python -m pytest tests/"""
import json
import os

import pyarrow.parquet as pq
import pytest

from models.ping import Ping
from services.generator.plan import build_plan
from services.generator.runner import run_generate
from services.generator.schema import PING_SCHEMA
from services.generator.verify import run_verify

SMALL = {
    "global_seed": 42,
    "start_date": "2026-01-01",
    "simulated_days": 2,
    "total_pings": 200_000,
    "tenant_count": 50,
    "device_block_size": 50,
    "shard_target_pings": 60_000,
}


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    root = tmp_path_factory.mktemp("runs")
    out = {}
    for name, seed, workers in [("one_worker", 42, 1), ("three_workers", 42, 3), ("seed_43", 43, 2)]:
        build_plan(SMALL, seed=seed, out_dir=root / name)
        out[name] = (root / name, run_generate(root / name, workers=workers, progress=False))
    return out


def test_schema_matches_ping_model():
    assert set(PING_SCHEMA.names) == set(Ping.model_fields)


def test_worker_count_does_not_change_output(runs):
    assert runs["one_worker"][1]["checksum"] == runs["three_workers"][1]["checksum"]


def test_different_seed_gives_different_data(runs):
    assert runs["one_worker"][1]["checksum"] != runs["seed_43"][1]["checksum"]


def test_one_file_per_shard_day_with_hive_dates(runs):
    out, manifest = runs["one_worker"]
    dates = sorted(os.listdir(out / "pings"))
    assert dates == ["date=2026-01-01", "date=2026-01-02"]
    assert len(manifest["files"]) == manifest["shards"] * SMALL["simulated_days"]


def test_verify_passes(runs):
    out, _ = runs["one_worker"]
    report = run_verify(out, compare=runs["three_workers"][0])
    failed = {k: v for k, v in report["checks"].items() if not v["ok"]}
    assert report["ok"], json.dumps(failed, indent=2)
    assert report["checks"]["compare"]["identical"]


def test_rerun_resumes_after_crash(runs):
    out, first = runs["seed_43"]
    victim = out / "pings" / first["files"][0]["path"]
    os.remove(victim)
    (out / "pings" / (first["files"][0]["path"] + ".tmp")).write_bytes(b"half-written")
    again = run_generate(out, workers=1, progress=False)
    assert again["checksum"] == first["checksum"]
    assert not list((out / "pings").rglob("*.tmp"))
    assert pq.read_table(victim).schema.equals(PING_SCHEMA, check_metadata=False)
