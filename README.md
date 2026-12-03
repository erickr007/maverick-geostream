# maverick-geostream

Streaming geolocation data platform: Kinesis → Flink → Iceberg + ClickHouse, Airflow on Kubernetes, load-tested at 1B events/day.

This repo starts with the **synthetic data generator**: a deterministic simulator of a location-SDK fleet (tenants, their geofences, their devices, and every GPS ping those devices send), sized from 1M pings on a laptop to 1B pings on one EC2 box.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python generator.py plan     --config config.example.yaml --out ./output    # tenants, geofences, devices, shard plan
python generator.py generate --out ./output --workers 8                     # pings, one file per shard per day
python generator.py verify   --out ./output                                 # integrity + distribution checks
python -m pytest tests/
```

`generate` builds the plan itself if `<out>/plan` doesn't exist yet (pass `--config`/`--seed` for that case).

### Proving determinism

```bash
python generator.py plan     --config config.example.yaml --out ./out_a
python generator.py generate --out ./out_a --workers 1
python generator.py plan     --config config.example.yaml --out ./out_b
python generator.py generate --out ./out_b --workers 8
python generator.py verify   --out ./out_a --compare ./out_b     # checks.compare.identical: true

python generator.py plan     --config config.example.yaml --seed 43 --out ./out_c
python generator.py generate --out ./out_c
python generator.py verify   --out ./out_a --compare ./out_c     # identical: false
```

## Pipeline

```
config.yaml ──plan──► output/plan/        tenants, geofences, devices, shard_plan  (seconds, single process)
                         │
                         ▼
            generate ── process pool ── generate_shard(spec) × N shards
                         │                   └─ for each day, for each block:
                         │                        generate_block_day → pyarrow table
                         ▼
               output/pings/date=YYYY-MM-DD/shard=NNNN.parquet
               output/run_manifest.json   (rows, sha256 per file, dataset checksum)
                         │
                         ▼
                      verify  ──► report (exit 1 if any check fails)
```

| Command | Module | What it does |
| --- | --- | --- |
| `plan` | `services/generator/plan.py` | Builds every table the pings depend on, and cuts devices into blocks and shards |
| `generate` | `services/generator/runner.py` → `shard.py` → `pings.py` | Runs every shard across a worker pool and writes Parquet |
| `verify` | `services/generator/verify.py` | Checks integrity and distributions; optionally compares two runs |

Per-device generation (in draw order, `pings.generate_block_day`):

| Step | Module | Produces |
| --- | --- | --- |
| Ping count | `pings.ping_count` | Poisson(expected_daily_pings) |
| Timestamps | `pings.ping_times` | sorted uniform epoch-ms within the day |
| Itinerary | `movement.itinerary` | waypoints: home → 1–3 anchors (travel + dwell) → home |
| True positions | `movement.positions_at` | linear interpolation between waypoints (no draws) |
| Accuracy | `noise.accuracy_m` | per-ping accuracy from the device's profile |
| GPS noise | `noise.apply_noise` | reported position = true + Gaussian error (68% within accuracy_m) |
| Spoofing | `spoof.tamper` | teleport / static_while_moving / fixed_accuracy, plus the `is_spoofed` label |
| Speed | `pings.reported_speed_mps` | Doppler-style speed from the true track; 0 on spoofed pings |
| IDs | `pings.ping_ids` | deterministic int64 `ping_id` |

## Determinism

Same plan + same seed ⇒ byte-identical Parquet files, regardless of worker count or completion order.

- Every random draw comes from a NumPy `Generator` built from `SeedSequence(seed, spawn_key=...)`. No `random`, `uuid4()` or `datetime.now()` anywhere.
- Plan streams use 1-element keys (`(0,)` tenants, `(1,)` geofences, `(2,)` devices). Pings use `(block_id, day)`, so each block-day is an independent stream that any worker can regenerate in isolation.
- **Draw order is part of the data contract.** Within a block, devices draw in `device_idx` order and each device draws in the order in the table above. Adding, removing or reordering a draw changes the data (that's fine, but it is a new dataset version).
- **`device_block_size` is part of the data's identity** (it decides the random streams). `shard_target_pings` and `--workers` are not: they only change how work is grouped.

## Blocks, shards and workers

| Concept | What it is | Decided by |
| --- | --- | --- |
| Device block | Fixed run of `device_block_size` consecutive devices. The unit of **randomness** | `plan`, fixed for the dataset |
| Shard | Whole consecutive blocks, volume-balanced to ~`shard_target_pings`. The unit of **work and output files** | `plan` (greedy cut; overshoots by at most one block) |
| Worker | An OS process that runs shards | `--workers` at run time |

Workers pull shards largest-first (so a big shard never starts last), use the `spawn` start method, and are recycled every 8 shards (`max_tasks_per_child`). One failed shard doesn't stop the others; the run exits non-zero and a rerun finishes the missing ones.

Blocks and shards exist only in the generator. Kinesis/Kafka "shards" and "partitions" later in the platform are a different thing.

## Output layout and schemas

```
output/
  plan/
    tenants.parquet  geofences.parquet  devices.parquet  shard_plan.parquet  plan_summary.json
  pings/
    date=2026-01-01/shard=0000.parquet …
  run_manifest.json
```

**Writes are atomic and resumable.** Each file is written to `*.tmp` and renamed into place when complete. A rerun skips finished files and discards stale temp files, so a crashed run can simply be run again.

**Pings files** are zstd-compressed, have 100,000-row row groups, and are sorted by `device_id` then `ts`. `date` is a Hive partition (from the directory name), not a stored column.

### pings (`services/generator/schema.py`)

| Column | Type | Notes |
| --- | --- | --- |
| `ping_id` | int64 | `(device_idx << 32) \| (day << 20) \| seq` — unique, deterministic, decodable |
| `device_id` | string | `d_000000123` |
| `tenant_id` | string | `t_0001` (the whale) … |
| `ts` | timestamp(ms, UTC) | simulated time, never wall-clock |
| `lat`, `lng` | float64 | reported (noisy, possibly spoofed) position |
| `accuracy_m` | float32 | the phone's claimed 68% error radius |
| `speed_mps` | float32 | reported speed; 0 on the first ping and on spoofed pings |
| `platform` | string | `ios` / `android` |
| `sdk_version` | string | |
| `is_spoofed` | bool | **ground-truth label**, for verification and ML; a real SDK never sends this |

### tenants

| Column | Type | Notes |
| --- | --- | --- |
| `tenant_id` | string | `t_0001` is the whale |
| `name` | string | |
| `plan_tier`, `industry` | int64 | enum codes (`models/tenant.py`) |
| `target_devices` | int64 | |
| `is_whale` | bool | |
| `home_metro`, `home_region`, `timezone` | string | |
| `created_at` | timestamp(ms, UTC) | |

### geofences

| Column | Type | Notes |
| --- | --- | --- |
| `geofence_id`, `tenant_id`, `name` | string | |
| `category` | string | store, parking_lot, warehouse, office, competitor |
| `shape_type` | string | `circle` for now |
| `center_lat`, `center_lng`, `radius_m` | float64 | radius between 50 and 300 m |
| `metro` | string | |

### devices

| Column | Type | Notes |
| --- | --- | --- |
| `device_idx` | int64 | dense 0…n-1; rows sorted by it (row-group pruning for shard reads) |
| `device_id`, `tenant_id`, `platform`, `sdk_version` | string | |
| `accuracy_profile` | string | high, medium, low |
| `behavior` | string | stationary, walking, driving, mixed |
| `expected_daily_pings` | int64 | 50, 300, 1500, 500 by behavior |
| `home_lat`, `home_lng` | float64 | |
| `anchor_lat`, `anchor_lng` | list\<float64\> | places the device visits |
| `is_spoofer` | bool | |
| `spoof_pattern` | string | `none` for honest devices |
| `installed_at` | timestamp(ms, UTC) | |
| `metro` | string | |

## Distributions

| What | How it's modeled | Config |
| --- | --- | --- |
| Tenant sizes | One whale with `whale_share` of devices; the rest lognormal (σ = `tenant_size_sigma`), every tenant ≥ 1 device | `whale_share`, `tenant_size_sigma`, `tenant_count` |
| Device count | Derived from the ping budget: `total_pings / (avg expected pings × days)` | `total_pings`, `behavior_mix`, `simulated_days` |
| Pings per device-day | Poisson around the behavior's rate (stationary 50, walking 300, driving 1,500, mixed 500) | `behavior_mix` |
| Homes | Gaussian around a metro center (85% in the tenant's home metro) | `metro_spread_km`, `device_home_metro_prob` |
| Anchors | 1–4 per device, Gaussian around home scaled by behavior (walkers ~1.5 km, drivers ~12 km); `geofence_anchor_prob` of them sit inside a tenant geofence within reach | `anchor_spread_km`, `max_anchors_per_device`, `geofence_anchor_prob` |
| Movement | Leave home 6–10 am, visit 1–3 anchors (dwell 0.5–3 h), walk at 1.4 m/s or drive at 12 m/s, return home; cut off at midnight | constants in `movement.py` |
| Accuracy | Normal per profile: high 5±2 m, medium 15±5 m, low 50±15 m, floor 3 m | `accuracy_mix` |
| GPS noise | Gaussian east/north offset, σ = accuracy / 1.515, so 68% of pings fall within `accuracy_m` | — |
| Spoofing | `spoofer_rate` of devices. Teleport and static spoof a window of 5–20 pings; fixed_accuracy affects the whole day | `spoofer_rate`, `spoof_pattern_mix` |

## Config options (`config.example.yaml`)

| Key | Week 3 | 1B run | Meaning |
| --- | --- | --- | --- |
| `global_seed` | 42 | 42 | Root of every random stream |
| `start_date`, `simulated_days` | 2026-01-01, 1 | same | Simulated calendar |
| `total_pings` | 1,000,000 | 1,000,000,000 | Ping budget; sizes the device fleet |
| `tenant_count` | 1,000 | 1,000 | Including the whale |
| `whale_share`, `tenant_size_sigma` | 0.40, 1.5 | same | Tenant size skew |
| `behavior_mix`, `ios_share`, `sdk_versions`, `accuracy_mix` | see file | same | Device attribute mixes |
| `spoofer_rate`, `spoof_pattern_mix` | 0.01, see file | same | Spoofing ground truth |
| `metro_spread_km`, `anchor_spread_km`, `device_home_metro_prob`, `max_anchors_per_device`, `geofence_anchor_prob` | see file | same | Geography |
| `geofences_base`, `geofences_per_sqrt_device`, `geofences_max_per_tenant`, `geofence_radius_m` | see file | same | Geofence counts and sizes |
| `device_block_size` | 100 | 1,000 | Unit of randomness. **Changing it changes the data** |
| `shard_target_pings` | 100,000 | 5,000,000 | Unit of work. Must be ≥ one block's expected pings |

## Verify checks

| Check | Passes when |
| --- | --- |
| `files` | Every shard-day file exists, has `PING_SCHEMA`, and no `.tmp` is left |
| `manifest_sha256` | File bytes match `run_manifest.json` |
| `ping_id_unique` | No duplicate `ping_id` (globally up to 50M rows, per file beyond that) |
| `volume` | Total pings are within 2% of the plan's expected total |
| `whale_share` | The whale's share of pings is within ±0.05 of `whale_share` |
| `long_tail` | The top 10% of non-whale tenants hold ≥ 30% of non-whale pings, and median < mean |
| `spoof_rate` | The device spoof rate is within a binomial tolerance of `spoofer_rate`, and only spoofers have spoofed pings |
| `impossible_speeds` | Implied speed between reported positions (allowing 5× accuracy) is over 100 m/s for ≥ 90% of teleport spoofers and for no honest device |
| `geofence_crossings` | Every day, some devices have pings both inside and outside one of their tenant's geofences (grid-cell spatial join) |
| `compare` | (with `--compare`) reports whether the two datasets' checksums are identical |

## Measured

Measured in a 2-vCPU Linux container, Python 3.13.

| Run | Result |
| --- | --- |
| Week 3 config (3,419 devices, 10 shards) | 990,900 pings, 31.6 MB, ~1.2 s with 1 worker. All checks pass; 1 and 8 workers give identical checksums |
| One 1B-scale shard (1,000-device blocks) | 4.87M pings in 5.4 s (~0.9M rows/s/core), 155 MB, ~300 MB peak RSS |
| 1B projection | 200 shards ≈ 18 core-minutes, ≈ 32 GB zstd Parquet, ≈ 300 MB RAM per worker |

At small scale, more workers is *slower*: spawning interpreters costs more than a 1-second job. Parallelism pays off at 1B.
