"""OpenLineage events for SkyFlow jobs (sent to Marquez in the ``lineage`` compose profile).

Enabled when ``OPENLINEAGE_URL`` is set; otherwise every call is a no-op, so the pipeline never
depends on the lineage backend. dbt model-level lineage comes from running dbt through ``dbt-ol``
(see :mod:`skyflow.warehouse.dbt_runner`). Inside Airflow tasks the run is linked to its task
through the ParentRunFacet (Airflow exports ``AIRFLOW_CTX_*`` variables to task processes).
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from urllib.parse import urlparse

from skyflow.utils.logging import get_logger

log = get_logger(__name__)
PRODUCER = "https://github.com/skyflow/skyflow"
_client = None


def enabled() -> bool:
    return bool(os.environ.get("OPENLINEAGE_URL"))


def namespace() -> str:
    return os.environ.get("OPENLINEAGE_NAMESPACE", "skyflow")


def _get_client():
    global _client
    if _client is None:
        from openlineage.client import OpenLineageClient
        from openlineage.client.transport.http import HttpConfig, HttpTransport

        _client = OpenLineageClient(transport=HttpTransport(HttpConfig(url=os.environ["OPENLINEAGE_URL"])))
    return _client


# ------------------------------------------------------------------ dataset naming (OpenLineage spec)
def lake_dataset(lake, layer: str, dataset: str) -> tuple[str, str]:
    if lake.backend == "local":
        return "file", lake.dataset_dir(layer, dataset)
    bucket, _, prefix = lake.dataset_dir(layer, dataset).partition("/")
    return f"s3://{bucket}", prefix


def http_dataset(url: str) -> tuple[str, str]:
    u = urlparse(url)
    return f"{u.scheme}://{u.netloc}", u.path or "/"


def postgres_dataset(pg_url: str, schema: str, table: str) -> tuple[str, str]:
    u = urlparse(pg_url.replace("postgresql+psycopg2://", "postgresql://"))
    return f"postgres://{u.hostname}:{u.port or 5432}", f"{u.path.lstrip('/')}.{schema}.{table}"


def duckdb_dataset(path: str, schema: str, table: str) -> tuple[str, str]:
    return f"duckdb://{path}", f"{os.path.splitext(os.path.basename(path))[0]}.{schema}.{table}"


def _parent_facet():
    dag, task, run = (
        os.environ.get(k) for k in ("AIRFLOW_CTX_DAG_ID", "AIRFLOW_CTX_TASK_ID", "AIRFLOW_CTX_DAG_RUN_ID")
    )
    if not (dag and task and run):
        return {}
    from openlineage.client.facet_v2 import parent_run

    run_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{dag}.{task}.{run}"))
    return {
        "parent": parent_run.ParentRunFacet(
            run=parent_run.Run(runId=run_uuid),
            job=parent_run.Job(namespace=namespace(), name=f"{dag}.{task}"),
        )
    }


@contextmanager
def lineage_run(
    job: str, inputs: list[tuple[str, str]] | None = None, outputs: list[tuple[str, str]] | None = None
) -> Iterator[str]:
    """Emit START, then COMPLETE or FAIL, for ``job`` reading ``inputs`` and writing ``outputs``.

    Datasets are ``(namespace, name)`` pairs. Yields the run id.
    """
    run_id = str(uuid.uuid4())
    if not enabled():
        yield run_id
        return
    from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState

    ins = [InputDataset(namespace=n, name=d) for n, d in (inputs or [])]
    outs = [OutputDataset(namespace=n, name=d) for n, d in (outputs or [])]

    def send(state):
        try:
            _get_client().emit(
                RunEvent(
                    eventType=state,
                    eventTime=datetime.now(UTC).isoformat(),
                    producer=PRODUCER,
                    run=Run(runId=run_id, facets=_parent_facet()),
                    job=Job(namespace=namespace(), name=job),
                    inputs=ins,
                    outputs=outs,
                )
            )
        except Exception as exc:  # noqa: BLE001 - lineage must never fail the pipeline
            log.warning("OpenLineage emit failed for %s: %s", job, exc)

    send(RunState.START)
    try:
        yield run_id
    except Exception:
        send(RunState.FAIL)
        raise
    send(RunState.COMPLETE)
