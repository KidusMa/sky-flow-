"""``skyflow`` command line: run any pipeline step locally, without Airflow.

skyflow ingest reference|flights|weather
skyflow demo-data --start 2026-11-27 --days 7      # labelled synthetic flights/weather
skyflow validate [--day YYYY-MM-DD]
skyflow silver [--day YYYY-MM-DD] [--days-back N]
skyflow gold [--select ...] | warehouse | dashboards
skyflow run-all [--demo]                           # the whole chain end to end
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta

from skyflow import pipelines
from skyflow.utils.storage import build_lake


def _print(obj) -> None:
    print(json.dumps(obj, indent=2, default=str))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        prog="skyflow", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    ing = sub.add_parser("ingest")
    ing.add_argument("source", choices=["reference", "flights", "weather"])
    demo = sub.add_parser(
        "demo-data", help="write synthetic (clearly tagged) flights/states/weather to bronze"
    )
    demo.add_argument("--start", default=None, help="first day, default = 7 days ago")
    demo.add_argument("--days", type=int, default=7)
    demo.add_argument("--flights-per-day", type=int, default=4000)
    sub.add_parser("purge-synthetic", help="delete synthetic bronze/silver files")
    for name in ("validate", "silver"):
        sp = sub.add_parser(name)
        sp.add_argument("--day", default=None)
        if name == "silver":
            sp.add_argument("--days-back", type=int, default=0)
    g = sub.add_parser("gold")
    g.add_argument("--select", default=None)
    g.add_argument("--full-refresh", action="store_true")
    sub.add_parser("warehouse")
    sub.add_parser("dashboards")
    sub.add_parser("superset", help="provision Superset dashboards from the same spec as Metabase")
    st = sub.add_parser("stream", help="Kafka streaming of OpenSky state vectors")
    st.add_argument("role", choices=["produce", "consume"])
    ml = sub.add_parser("ml", help="export delay features and train the baseline model")
    ml.add_argument("--test-days", type=int, default=2)
    ra = sub.add_parser("run-all")
    ra.add_argument("--demo", action="store_true", help="use synthetic flights/weather instead of live APIs")
    ra.add_argument("--days", type=int, default=7)
    ra.add_argument("--skip-warehouse", action="store_true")
    a = p.parse_args(argv)

    if a.cmd == "ingest":
        fn = {
            "reference": pipelines.ingest_reference,
            "flights": pipelines.ingest_flights,
            "weather": pipelines.ingest_weather,
        }[a.source]
        _print(fn())
    elif a.cmd == "demo-data":
        from skyflow.ingestion.synthetic import write_synthetic

        start = (
            datetime.fromisoformat(a.start).replace(tzinfo=UTC)
            if a.start
            else datetime.now(UTC) - timedelta(days=a.days)
        )
        _print([r.as_dict() for r in write_synthetic(build_lake(), start, a.days, a.flights_per_day)])
    elif a.cmd == "purge-synthetic":
        lake = build_lake()
        removed = []
        for layer in ("bronze", "silver"):
            for ds in ("flight", "flights", "flight_states", "weather", "aircraft_registry"):
                for f in lake.list_files(layer, ds):
                    if "synthetic" in f.rsplit("/", 1)[-1] or layer == "silver":
                        lake.filesystem.delete_file(f)
                        removed.append(f)
        _print(
            {"removed": len(removed), "note": "re-run `skyflow silver` to rebuild silver from real bronze"}
        )
    elif a.cmd == "validate":
        _print(pipelines.validate_bronze(a.day))
    elif a.cmd == "silver":
        _print(pipelines.build_silver(a.day, days_back=a.days_back))
    elif a.cmd == "gold":
        _print(pipelines.build_gold(a.select, a.full_refresh))
        _print(pipelines.export_gold())
    elif a.cmd == "warehouse":
        _print(pipelines.load_warehouse())
    elif a.cmd == "dashboards":
        _print(pipelines.refresh_dashboards())
    elif a.cmd == "superset":
        from skyflow.dashboard.superset import provision_from_env

        _print(provision_from_env())
    elif a.cmd == "stream":
        from skyflow.streaming import opensky_stream as stream

        _print({"messages": stream.run_producer() if a.role == "produce" else stream.run_consumer()})
    elif a.cmd == "ml":
        _print(pipelines.build_ml_features_and_train(a.test_days))
    elif a.cmd == "run-all":
        lake = build_lake()
        today = datetime.now(UTC)
        _print(pipelines.ingest_reference(lake, include_registry=not a.demo))
        pipelines.build_silver(today, lake, days_back=0)  # reference silver first: demo + weather need it
        if a.demo:
            from skyflow.ingestion.synthetic import write_synthetic

            write_synthetic(lake, today - timedelta(days=a.days), a.days)
        else:
            _print(pipelines.ingest_flights(lake))
            _print(pipelines.ingest_weather(lake))
        for d in range(a.days, -1, -1):
            pipelines.validate_bronze(today - timedelta(days=d), lake=lake)
        _print(pipelines.build_silver(today, lake, days_back=a.days)["validation"])
        _print(pipelines.build_gold())
        pipelines.export_gold(lake)
        if not a.skip_warehouse:
            _print(pipelines.load_warehouse())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
