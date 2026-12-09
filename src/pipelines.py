"""Pipeline entry points shared by the Airflow DAGs and the ``skyflow`` CLI.

Each function is idempotent for its inputs so Airflow retries and backfills are safe.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from skyflow.transformation import silver
from skyflow.transformation.codes import AirportResolver
from skyflow.utils import lineage as ol
from skyflow.utils.config import load_settings
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake, build_lake
from skyflow.utils.timeutils import utcnow
from skyflow.validation import runner

log = get_logger(__name__)

REFERENCE_DATASETS = ["countries", "airports", "airlines", "aircraft_types", "routes"]
EVENT_DATASETS = ["flights", "flight_states", "weather"]


def _day(day: datetime | str | None) -> datetime:
    if day is None:
        d = utcnow()
    elif isinstance(day, str):
        d = datetime.fromisoformat(day)
    else:
        d = day
    if d.tzinfo is None:
        from datetime import UTC

        d = d.replace(tzinfo=UTC)
    return d.replace(hour=0, minute=0, second=0, microsecond=0)


# ----------------------------------------------------------------------------- ingestion
def ingest_reference(lake: Lake | None = None, include_registry: bool | None = None) -> list[dict[str, Any]]:
    from skyflow.ingestion.openflights import ingest_openflights
    from skyflow.ingestion.opensky import ingest_aircraft_registry
    from skyflow.ingestion.ourairports import ingest_ourairports

    settings = load_settings()
    lake = lake or build_lake(settings)
    with ol.lineage_run(
        "ingest.ourairports",
        [
            ol.http_dataset(f"{settings['sources']['ourairports']['base_urls'][0]}/{f}")
            for f in settings["sources"]["ourairports"]["files"]
        ],
        [ol.lake_dataset(lake, "bronze", d) for d in ("airport", "country")],
    ):
        results = [r.as_dict() for r in ingest_ourairports(lake, settings)]
    with ol.lineage_run(
        "ingest.openflights",
        [
            ol.http_dataset(f"{settings['sources']['openflights']['base_urls'][0]}/{f}")
            for f in settings["sources"]["openflights"]["files"].values()
        ],
        [ol.lake_dataset(lake, "bronze", d) for d in ("airline", "routes", "aircraft")],
    ):
        results += [r.as_dict() for r in ingest_openflights(lake, settings)]
    if (
        include_registry
        if include_registry is not None
        else settings["sources"]["opensky"].get("aircraft_db_url")
    ):
        try:
            results.append(ingest_aircraft_registry(lake, settings).as_dict())
        except Exception as exc:  # noqa: BLE001 - optional enrichment must not block reference data
            log.warning("aircraft registry download skipped: %s", exc)
    return results


def ingest_flights(lake: Lake | None = None, end: datetime | None = None) -> list[dict[str, Any]]:
    from skyflow.ingestion.opensky import OpenSkyClient, ingest_flights, ingest_states

    settings = load_settings()
    lake = lake or build_lake(settings)
    client = OpenSkyClient(settings)
    base = settings["sources"]["opensky"]["base_url"]
    with ol.lineage_run(
        "ingest.opensky_states",
        [ol.http_dataset(f"{base}/states/all")],
        [ol.lake_dataset(lake, "bronze", "flight_states")],
    ):
        states = ingest_states(lake, settings, client).as_dict()
    with ol.lineage_run(
        "ingest.opensky_flights",
        [ol.http_dataset(f"{base}/flights/all")],
        [ol.lake_dataset(lake, "bronze", "flight")],
    ):
        flights = ingest_flights(lake, settings, client, end=end).as_dict()
    return [states, flights]


def ingest_weather(lake: Lake | None = None) -> dict[str, Any]:
    from skyflow.ingestion.noaa_weather import ingest_weather as _ingest

    settings = load_settings()
    lake = lake or build_lake(settings)
    with ol.lineage_run(
        "ingest.noaa_metar",
        [
            ol.http_dataset(settings["sources"]["noaa"]["base_url"]),
            ol.lake_dataset(lake, "silver", "airports"),
        ],
        [ol.lake_dataset(lake, "bronze", "weather")],
    ):
        return _ingest(lake).as_dict()


# ----------------------------------------------------------------------------- validation
def _standardized_bronze(lake: Lake, dataset: str, day: datetime) -> Any:
    src = silver.BRONZE_SOURCE[dataset]
    if dataset in EVENT_DATASETS:
        bronze = lake.read("bronze", src, since=day, until=day)
    else:
        bronze = lake.read("bronze", src, latest_snapshot_only=True)
    if bronze.empty:
        return None
    resolver = None
    if dataset == "routes":
        airports = lake.read("silver", "airports")
        if airports.empty:  # first run: resolve against freshly cleaned bronze airports
            airports = silver.clean_airports(
                silver.standardize_airports(lake.read("bronze", "airport", latest_snapshot_only=True))
            ).clean
        resolver = AirportResolver(airports)
    return silver.standardize(dataset, bronze, lake, resolver)


def validate_bronze(
    day: datetime | str | None = None, datasets: list[str] | None = None, lake: Lake | None = None
) -> list[dict[str, Any]]:
    settings = load_settings()
    lake = lake or build_lake(settings)
    day = _day(day)
    suites = runner.load_suites()
    outcomes = []
    names = datasets or REFERENCE_DATASETS + EVENT_DATASETS
    with ol.lineage_run(
        "validate.bronze",
        [ol.lake_dataset(lake, "bronze", silver.BRONZE_SOURCE[d]) for d in names],
        [ol.lake_dataset(lake, "quality", "validation_results")],
    ):
        outcomes = _validate_bronze(lake, day, names, suites)
    if outcomes:
        runner.record(lake, outcomes)
    runner.enforce(outcomes, settings["validation"].get("fail_on_critical", True))
    return [o.summary() for o in outcomes]


def _validate_bronze(lake: Lake, day: datetime, names: list[str], suites: dict) -> list:
    outcomes = []
    for ds in names:
        df = _standardized_bronze(lake, ds, day)
        if df is None:
            log.info("validation: no bronze data for %s on %s", ds, day.date())
            continue
        refs = runner.reference_sets_for(suites.get(ds, []), lake)
        outcomes.append(runner.validate_frame(df, ds, "bronze", refs))
    return outcomes


# ----------------------------------------------------------------------------- silver
def build_silver(
    day: datetime | str | None = None, lake: Lake | None = None, reference: bool = True, days_back: int = 0
) -> dict[str, Any]:
    settings = load_settings()
    lake = lake or build_lake(settings)
    day = _day(day)
    report: dict[str, Any] = {"reference": [], "events": []}
    entities = (silver.REFERENCE if reference else []) + silver.EVENTS
    with ol.lineage_run(
        "transform.silver",
        [ol.lake_dataset(lake, "bronze", silver.BRONZE_SOURCE[e]) for e in entities],
        [ol.lake_dataset(lake, "silver", e) for e in entities]
        + [ol.lake_dataset(lake, "quarantine", e) for e in entities],
    ):
        if reference:
            report["reference"] = silver.build_reference(lake)
        for offset in range(days_back, -1, -1):
            report["events"] += silver.build_events(lake, day - timedelta(days=offset))
        report["empty_schemas_created"] = silver.ensure_silver_schemas(lake)
    # strict gate on the cleaned output
    suites = runner.load_suites()
    outcomes = []
    built = {r["entity"] for r in report["reference"] + report["events"]}
    for ds in [d for d in REFERENCE_DATASETS + EVENT_DATASETS if d in built]:
        df = (
            lake.read("silver", ds, since=day, until=day) if ds in EVENT_DATASETS else lake.read("silver", ds)
        )
        if df.empty:
            continue
        outcomes.append(
            runner.validate_frame(df, ds, "silver", runner.reference_sets_for(suites.get(ds, []), lake))
        )
    if outcomes:
        runner.record(lake, outcomes)
    runner.enforce(outcomes, settings["validation"].get("fail_on_critical", True))
    report["validation"] = [o.summary() for o in outcomes]
    return report


# ----------------------------------------------------------------------------- gold / warehouse / bi
def build_gold(select: str | None = None, full_refresh: bool = False) -> dict[str, Any]:
    from skyflow.warehouse.dbt_runner import run_dbt

    args = ["build"] + (["--select", select] if select else []) + (["--full-refresh"] if full_refresh else [])
    return run_dbt(args)


def export_gold(lake: Lake | None = None) -> list[str]:
    from skyflow.warehouse.loader import export_gold_parquet

    return export_gold_parquet(lake or build_lake())


def load_warehouse() -> dict[str, int]:
    import os

    from skyflow.warehouse.loader import FACT_AND_DIM_TABLES, load_gold_to_postgres

    settings = load_settings()
    duck = str(settings["warehouse"]["duckdb_path"])
    pg = os.environ.get(settings["warehouse"].get("postgres_url_env", "SKYFLOW_WAREHOUSE_URL"), "")
    schema = settings["warehouse"].get("schema", "gold")
    with ol.lineage_run(
        "warehouse.load_postgres",
        [ol.duckdb_dataset(duck, "gold", t) for t in FACT_AND_DIM_TABLES],
        [ol.postgres_dataset(pg, schema, t) for t in FACT_AND_DIM_TABLES] if pg else [],
    ):
        return load_gold_to_postgres()


def refresh_dashboards() -> dict[str, Any]:
    from skyflow.dashboard.metabase import provision

    return provision()


# ----------------------------------------------------------------------------- ml
def build_ml_features_and_train(test_days: int = 2) -> dict[str, Any]:
    from skyflow.ml.delay_model import export_features, train

    path = export_features()
    result = train(test_days=test_days)
    return {
        "features": path,
        "model": result.model_path,
        "metrics": {k: result.metrics[k] for k in ("train_rows", "test_rows", "roc_auc", "pr_auc", "brier")},
    }
