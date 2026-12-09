"""Great Expectations validation for SkyFlow datasets.

Suites are declared in ``configs/expectations/suites.yaml`` and built programmatically with the
GX 1.x fluent API against in-memory pandas batches (no GX project folder to keep in sync).
"""

from __future__ import annotations

import contextlib
import io
import os
from dataclasses import dataclass, field
from datetime import datetime
from functools import lru_cache
from typing import Any

import pandas as pd
import yaml
from skyflow.utils import metrics
from skyflow.utils.config import resolve_path
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake
from skyflow.utils.timeutils import utcnow

os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402

log = get_logger(__name__)
SUITES_FILE = "configs/expectations/suites.yaml"
_META_KEYS = {"type", "critical", "mostly", "silver", "value_set_from"}


class ValidationFailed(RuntimeError):
    pass


@dataclass
class ValidationOutcome:
    dataset: str
    gate: str
    success: bool
    critical_failures: list[str] = field(default_factory=list)
    results: list[dict[str, Any]] = field(default_factory=list)
    row_count: int = 0

    def summary(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "gate": self.gate,
            "success": self.success,
            "rows": self.row_count,
            "evaluated": len(self.results),
            "failed": sum(not r["success"] for r in self.results),
            "critical_failures": self.critical_failures,
        }


@lru_cache(maxsize=1)
def load_suites(path: str = SUITES_FILE) -> dict[str, list[dict[str, Any]]]:
    with resolve_path(path).open() as fh:
        return yaml.safe_load(fh)


def _class_for(expectation_type: str):
    name = "".join(p.capitalize() for p in expectation_type.split("_"))
    try:
        return getattr(gxe, name)
    except AttributeError as exc:
        raise ValueError(f"unknown expectation {expectation_type}") from exc


def _context():
    ctx = gx.get_context(mode="ephemeral")
    try:
        from great_expectations.data_context.types.base import ProgressBarsConfig

        with contextlib.redirect_stdout(io.StringIO()):  # GX echoes the config change
            ctx.variables.progress_bars = ProgressBarsConfig(globally=False)
    except Exception:  # noqa: BLE001 - cosmetic only
        pass
    return ctx


def build_suite(
    dataset: str, specs: list[dict[str, Any]], gate: str, reference_sets: dict[str, set] | None = None
) -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name=f"{dataset}_{gate}")
    for spec in specs:
        if gate == "silver" and spec.get("silver") is False:
            continue
        kwargs = {k: v for k, v in spec.items() if k not in _META_KEYS}
        if "value_set_from" in spec:
            values = (reference_sets or {}).get(spec["value_set_from"])
            if values is None:
                log.warning(
                    "skip %s on %s: reference %s unavailable", spec["type"], dataset, spec["value_set_from"]
                )
                continue
            kwargs["value_set"] = sorted(values)
        if "row_condition" in kwargs:
            kwargs.setdefault("condition_parser", "pandas")
        mostly = 1.0 if gate == "silver" else spec.get("mostly", 1.0)
        if spec["type"].startswith("expect_column_values"):
            kwargs["mostly"] = mostly
        kwargs["meta"] = {"critical": bool(spec.get("critical", False))}
        suite.add_expectation(_class_for(spec["type"])(**kwargs))
    return suite


def reference_sets_for(specs: list[dict[str, Any]], lake: Lake) -> dict[str, set]:
    out: dict[str, set] = {}
    for spec in specs:
        ref = spec.get("value_set_from")
        if ref and ref not in out:
            table, column = ref.split(".", 1)
            if lake.exists("silver", table):
                df = lake.read("silver", table)
                if column in df:
                    out[ref] = set(df[column].dropna().astype(str))
    return out


def validate_frame(
    df: pd.DataFrame,
    dataset: str,
    gate: str = "bronze",
    reference_sets: dict[str, set] | None = None,
    specs: list[dict[str, Any]] | None = None,
) -> ValidationOutcome:
    specs = specs if specs is not None else load_suites().get(dataset, [])
    ctx = _context()  # suites need an active context before expectations are added
    suite = build_suite(dataset, specs, gate, reference_sets)
    if not suite.expectations:
        return ValidationOutcome(dataset, gate, True, row_count=len(df))
    batch_def = (
        ctx.data_sources.add_pandas(f"{dataset}_src")
        .add_dataframe_asset(dataset)
        .add_batch_definition_whole_dataframe("all")
    )
    suite = ctx.suites.add(suite)
    # GX's pandas engine dislikes pandas extension dtypes in a few metrics; hand it plain objects/floats
    plain = df.copy()
    for col in plain.columns:
        if str(plain[col].dtype) in {"string", "boolean"}:
            plain[col] = plain[col].astype(object).where(plain[col].notna(), None)
        elif str(plain[col].dtype).startswith(("Int", "Float")):
            plain[col] = plain[col].astype("float64")
    result = batch_def.get_batch(batch_parameters={"dataframe": plain}).validate(suite)
    rows, critical = [], []
    for r in result.results:
        cfg = r.expectation_config
        res = r.result or {}
        entry = {
            "expectation": cfg.type,
            "column": cfg.kwargs.get("column"),
            "success": bool(r.success),
            "critical": bool((cfg.meta or {}).get("critical")),
            "unexpected_percent": res.get("unexpected_percent"),
            "unexpected_count": res.get("unexpected_count"),
            "observed_value": res.get("observed_value"),
            "exception": (r.exception_info or {}).get("exception_message") if not r.success else None,
        }
        rows.append(entry)
        if entry["critical"] and not entry["success"]:
            critical.append(f"{entry['expectation']}({entry['column']})")
    return ValidationOutcome(dataset, gate, bool(result.success), critical, rows, len(df))


def record(lake: Lake, outcomes: list[ValidationOutcome], run_ts: datetime | None = None) -> None:
    """Persist results: a JSON report per run and an append-only Parquet log for dashboards."""
    run_ts = run_ts or utcnow()
    lake.write_json(
        [o.summary() | {"results": o.results} for o in outcomes],
        "quality",
        f"reports/{run_ts:%Y%m%dT%H%M%S}_{outcomes[0].gate if outcomes else 'empty'}.json",
    )
    rows = [
        {
            "run_ts": run_ts,
            "dataset": o.dataset,
            "gate": o.gate,
            "expectation": r["expectation"],
            "column": r["column"],
            "success": r["success"],
            "critical": r["critical"],
            "unexpected_percent": r["unexpected_percent"],
            "rows_checked": o.row_count,
        }
        for o in outcomes
        for r in o.results
    ]
    if rows:
        lake.write(pd.DataFrame(rows), "quality", "validation_results", partition_ts=run_ts)


def enforce(outcomes: list[ValidationOutcome], fail_on_critical: bool = True) -> None:
    bad = [o for o in outcomes if o.critical_failures]
    for o in outcomes:
        failed = sum(not r["success"] for r in o.results)
        metrics.gauge("validation_failed_expectations", failed, dataset=o.dataset, gate=o.gate)
        metrics.gauge(
            "validation_critical_failures", len(o.critical_failures), dataset=o.dataset, gate=o.gate
        )
    for o in outcomes:
        log.info("validation %s/%s success=%s %s", o.gate, o.dataset, o.success, o.critical_failures or "")
    if bad and fail_on_critical:
        raise ValidationFailed("; ".join(f"{o.dataset}: {', '.join(o.critical_failures)}" for o in bad))
