"""maverick-geostream synthetic data generator.

    python generator.py plan     --config config.example.yaml --out ./output
    python generator.py generate --out ./output --workers 8
    python generator.py verify   --out ./output [--compare ./output_other]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

try:
    import yaml
except ImportError:  # pragma: no cover - handled at runtime
    yaml = None

from api.dependencies import Settings
from services.generator.plan import build_plan
from services.generator.runner import run_generate
from services.generator.verify import run_verify


def _load_settings(config_path: str | None) -> Settings:
    if config_path is None:
        return Settings()

    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")

    raw_text = path.read_text(encoding="utf-8")
    if path.suffix.lower() in {".yaml", ".yml"}:
        if yaml is None:
            raise RuntimeError("PyYAML is required for YAML config files. Install it with: pip install PyYAML")
        data = yaml.safe_load(raw_text) or {}
    else:
        data = json.loads(raw_text)

    if not isinstance(data, dict):
        raise ValueError(f"Config file must contain a dictionary object: {path}")

    return Settings(**data)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="generator")
    subparsers = parser.add_subparsers(dest="command", required=True)

    plan_parser = subparsers.add_parser("plan", help="Build tenants, geofences, devices and the shard plan")
    plan_parser.add_argument("--config", type=str, default=None, help="Config file (YAML or JSON)")
    plan_parser.add_argument("--seed", type=int, default=None, help="Override global_seed")
    plan_parser.add_argument("--out", type=str, default="./output", help="Output root; the plan goes to <out>/plan")

    generate_parser = subparsers.add_parser("generate", help="Generate pings for every shard in the plan")
    generate_parser.add_argument("--out", type=str, default="./output", help="Output root holding <out>/plan")
    generate_parser.add_argument("--workers", type=int, default=min(8, os.cpu_count() or 1),
                                 help="Worker processes (does not change the output)")
    generate_parser.add_argument("--config", type=str, default=None,
                                 help="Only used to build a plan if <out>/plan does not exist yet")
    generate_parser.add_argument("--seed", type=int, default=None,
                                 help="Only used to build a plan if <out>/plan does not exist yet")

    verify_parser = subparsers.add_parser("verify", help="Check the output's integrity and distributions")
    verify_parser.add_argument("--out", type=str, default="./output", help="Output root to verify")
    verify_parser.add_argument("--compare", type=str, default=None,
                               help="Another output root: report whether the two datasets are identical")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "plan":
            summary = build_plan(_load_settings(args.config), seed=args.seed, out_dir=args.out)
            print(json.dumps(summary, indent=2, sort_keys=True))
            return 0

        if args.command == "generate":
            plan_file = Path(args.out) / "plan" / "shard_plan.parquet"
            if not plan_file.exists():
                print(f"No plan in {args.out}; building one first", flush=True)
                build_plan(_load_settings(args.config), seed=args.seed, out_dir=args.out)
            elif args.seed is not None or args.config is not None:
                print("Note: --seed/--config are ignored because a plan already exists; "
                      "rerun `plan` to change them", file=sys.stderr)
            manifest = run_generate(args.out, workers=args.workers)
            summary = {k: v for k, v in manifest.items() if k != "files"}
            print(json.dumps(summary, indent=2))
            return 0 if not manifest["failures"] else 1

        if args.command == "verify":
            report = run_verify(args.out, compare=args.compare)
            print(json.dumps(report, indent=2))
            return 0 if report["ok"] else 1

        parser.error(f"Unknown command: {args.command}")
        return 2
    except Exception as exc:  # pragma: no cover - CLI error path
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # required: spawned workers re-import this module and must not rerun main()
    raise SystemExit(main())
