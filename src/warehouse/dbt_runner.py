"""Run dbt programmatically against the silver layer (local folder or MinIO)."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from skyflow.utils import metrics
from skyflow.utils.config import PROJECT_ROOT, load_settings, resolve_path
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import build_lake

log = get_logger(__name__)
DBT_DIR = PROJECT_ROOT / "dbt"


class DbtFailed(RuntimeError):
    pass


def dbt_env(settings: dict[str, Any] | None = None) -> dict[str, str]:
    settings = settings or load_settings()
    lake = build_lake(settings)
    silver = lake.uri("silver", "").rstrip("/")
    env = {
        "SKYFLOW_SILVER_PATH": silver,
        "SKYFLOW_SILVER_URI": silver,
        "SKYFLOW_TABLE_FORMAT": lake.table_format,
        "SKYFLOW_DUCKDB_PATH": str(resolve_path(settings["warehouse"]["duckdb_path"])),
        "SKYFLOW_DBT_TARGET": {"minio": "minio", "s3": "s3"}.get(lake.backend, "local"),
    }
    if lake.backend == "minio":
        env["MINIO_ENDPOINT_HOST"] = settings["storage"]["minio"]["endpoint"].split("://", 1)[-1]
    if lake.storage_options:  # delta-rs (dbt delta plugin) reads object-store settings from AWS_* env
        env.update({k: v for k, v in lake.storage_options.items() if k.startswith("AWS_") and v})
    return env


def run_dbt(args: list[str], settings: dict[str, Any] | None = None) -> dict[str, Any]:
    """Run dbt in a subprocess (isolates dbt's global state and its DuckDB connection) and
    summarise ``run_results.json``."""
    env = {**os.environ, **dbt_env(settings)}
    resolve_path(env["SKYFLOW_DUCKDB_PATH"]).parent.mkdir(parents=True, exist_ok=True)
    target = Path(_arg(args, "--target-path") or DBT_DIR / "target")
    full = [*args, "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    if "--target-path" not in args:
        full += ["--target-path", str(target)]
    if env["SKYFLOW_TABLE_FORMAT"] == "delta" and "--threads" not in args:
        full += ["--threads", "1"]  # dbt-duckdb's delta source plugin is not thread-safe
    cmd = [sys.executable, "-c", "import sys; from dbt.cli.main import cli; sys.exit(cli())", *full]
    dbt_ol = shutil.which("dbt-ol")
    if env.get("OPENLINEAGE_URL") and dbt_ol:
        # dbt-ol wraps dbt and emits one OpenLineage job per model with column-level inputs/outputs
        cmd = [dbt_ol, *full]
        env.setdefault("OPENLINEAGE_NAMESPACE", "skyflow")
    log.info("dbt %s", " ".join(full))
    with metrics.timed("dbt_duration", command=args[0] if args else "dbt"):
        proc = subprocess.run(cmd, env=env, cwd=DBT_DIR, capture_output=True, text=True)
    if proc.stdout:
        log.info(proc.stdout[-4000:])
    summary: dict[str, Any] = {
        "command": " ".join(args),
        "success": proc.returncode == 0,
        "statuses": {},
        "failures": [],
    }
    results_file = target / "run_results.json"
    if results_file.exists():
        for r in json.loads(results_file.read_text()).get("results", []):
            st = r.get("status")
            summary["statuses"][st] = summary["statuses"].get(st, 0) + 1
            if st in {"error", "fail"}:
                summary["failures"].append(f"{r.get('unique_id')}: {r.get('message')}")
    metrics.gauge("dbt_failures", len(summary["failures"]))
    if proc.returncode != 0:
        raise DbtFailed(
            f"dbt {' '.join(args)} failed: {summary['failures'] or proc.stdout[-2000:] + proc.stderr[-2000:]}"
        )
    return summary


def _arg(args: list[str], name: str) -> str | None:
    return args[args.index(name) + 1] if name in args and args.index(name) + 1 < len(args) else None
