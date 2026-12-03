"""Tiny Athena client: run a statement, wait, return rows and the statistics the benchmarks record."""
from __future__ import annotations

import os
import time

import boto3

REGION = os.environ.get("AWS_REGION", "us-east-1")
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "geostream")
DATABASE = os.environ.get("ATHENA_DATABASE", "geostream")
PRICE_PER_TB = 5.0                 # USD per TB scanned (us-east-1)
MIN_BILLED_BYTES = 10 * 1024 ** 2  # every query is billed at least 10 MB

_client = None


def client():
    global _client
    if _client is None:
        _client = boto3.client("athena", region_name=REGION)
    return _client


def run(sql: str, *, fetch: bool = True, max_rows: int = 1000) -> dict:
    """Run one statement to completion. Raises with Athena's reason if it fails."""
    qid = client().start_query_execution(
        QueryString=sql,
        WorkGroup=WORKGROUP,
        QueryExecutionContext={"Database": DATABASE},
        ResultReuseConfiguration={"ResultReuseByAgeConfiguration": {"Enabled": False}},  # always really run
    )["QueryExecutionId"]
    delay = 0.25
    while True:
        q = client().get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = q["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(delay)
        delay = min(delay * 1.5, 2.0)
    if state != "SUCCEEDED":
        raise RuntimeError(f"{state}: {q['Status'].get('StateChangeReason', '')}\n{sql}")

    s = q.get("Statistics", {})
    scanned = int(s.get("DataScannedInBytes", 0))
    out = {
        "query_id": qid,
        "bytes_scanned": scanned,
        "cost_usd": max(scanned, MIN_BILLED_BYTES) / 1024 ** 4 * PRICE_PER_TB if scanned else 0.0,
        "total_ms": s.get("TotalExecutionTimeInMillis"),
        "engine_ms": s.get("EngineExecutionTimeInMillis"),
        "planning_ms": s.get("QueryPlanningTimeInMillis"),
        "queue_ms": s.get("QueryQueueTimeInMillis"),
    }
    try:  # rows actually read after partition and row-group pruning
        rt = client().get_query_runtime_statistics(QueryExecutionId=qid)["QueryRuntimeStatistics"]
        out["input_rows"] = rt.get("Rows", {}).get("InputRows")
    except Exception:
        out["input_rows"] = None
    if fetch:
        res = client().get_query_results(QueryExecutionId=qid, MaxResults=min(max_rows, 1000))
        rows = [[c.get("VarCharValue") for c in r["Data"]] for r in res["ResultSet"]["Rows"]]
        out["columns"], out["rows"] = (rows[0], rows[1:]) if rows else ([], [])
    return out
