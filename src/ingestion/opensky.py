"""OpenSky Network REST API client: live state vectors and flights (origin/destination).

Rate limiting
-------------
* Anonymous: 400 credits/day per endpoint family, 10 s resolution, latest states only.
* Free account (OAuth2 client credentials): 4,000 credits/day, up to 1 h history for states.
* ``/states/all`` for the whole world costs 4 credits; smaller bounding boxes cost less.
* ``/flights/all`` accepts at most a 2 h window and answers 404 when no flights match.
* When credits are exhausted the API answers 429 with ``X-Rate-Limit-Retry-After-Seconds``.

We (1) never call faster than ``min_seconds_between_calls``, (2) track remaining credits from
``X-Rate-Limit-Remaining`` and stop early, and (3) if a 429 asks us to wait longer than
``max_retry_after_seconds`` we raise :class:`RateLimitExceeded` so Airflow retries later instead of
holding a worker slot. Credentials are optional: without them we run anonymously.
"""

from __future__ import annotations

import contextlib
import os
import time
from datetime import datetime, timedelta
from typing import Any

import pandas as pd
import requests
from skyflow.ingestion.base import IngestionResult, write_bronze
from skyflow.utils import metrics
from skyflow.utils.config import load_settings
from skyflow.utils.http import RateLimiter, RateLimitExceeded, build_session, request_with_retry
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake, build_lake
from skyflow.utils.timeutils import floor_hour, utcnow

log = get_logger(__name__)

STATE_FIELDS = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category",
]
FLIGHT_FIELDS = [
    "icao24",
    "firstSeen",
    "estDepartureAirport",
    "lastSeen",
    "estArrivalAirport",
    "callsign",
    "estDepartureAirportHorizDistance",
    "estDepartureAirportVertDistance",
    "estArrivalAirportHorizDistance",
    "estArrivalAirportVertDistance",
    "departureAirportCandidatesCount",
    "arrivalAirportCandidatesCount",
]
MAX_FLIGHT_WINDOW = timedelta(hours=2)


class OpenSkyClient:
    def __init__(
        self,
        settings: dict[str, Any] | None = None,
        session: requests.Session | None = None,
        sleep=time.sleep,
        clock=time.monotonic,
    ):
        self.settings = settings or load_settings()
        self.cfg = self.settings["sources"]["opensky"]
        self.http = self.settings["http"]
        self.session = session or build_session(self.settings)
        self.sleep = sleep
        self.limiter = RateLimiter(self.cfg.get("min_seconds_between_calls", 10), clock=clock, sleep=sleep)
        self.client_id = os.environ.get(self.cfg.get("client_id_env", "OPENSKY_CLIENT_ID"))
        self.client_secret = os.environ.get(self.cfg.get("client_secret_env", "OPENSKY_CLIENT_SECRET"))
        self._token: str | None = None
        self._token_expiry = 0.0
        self.remaining_credits: int | None = None
        self._clock = clock

    @property
    def authenticated(self) -> bool:
        return bool(self.client_id and self.client_secret)

    # ------------------------------------------------------------------ auth
    def _bearer(self) -> dict[str, str]:
        if not self.authenticated:
            return {}
        if not self._token or self._clock() >= self._token_expiry:
            resp = request_with_retry(
                self.session,
                "POST",
                self.cfg["token_url"],
                data={
                    "grant_type": "client_credentials",
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                },
                max_retries=3,
                sleep=self.sleep,
                timeout=self.http.get("timeout_seconds", 60),
            )
            payload = resp.json()
            self._token = payload["access_token"]
            # refresh a minute early; tokens live ~30 minutes
            self._token_expiry = self._clock() + int(payload.get("expires_in", 1800)) - 60
        return {"Authorization": f"Bearer {self._token}"}

    # ------------------------------------------------------------------ core
    def _get(self, path: str, params: dict[str, Any]) -> requests.Response:
        if self.remaining_credits is not None and self.remaining_credits <= 0:
            raise RateLimitExceeded("OpenSky credits exhausted for today", retry_after=None)
        url = f"{self.cfg['base_url'].rstrip('/')}{path}"
        resp = request_with_retry(
            self.session,
            "GET",
            url,
            params=params,
            headers=self._bearer(),
            limiter=self.limiter,
            sleep=self.sleep,
            ok_status=(200, 401, 404),
            max_retries=self.http.get("max_retries", 5),
            backoff_factor=self.http.get("backoff_factor", 2.0),
            max_wait=self.cfg.get("max_retry_after_seconds", 900),
            timeout=self.http.get("timeout_seconds", 60),
        )
        if resp.status_code == 401 and self.authenticated:  # token expired early
            self._token = None
            resp = request_with_retry(
                self.session,
                "GET",
                url,
                params=params,
                headers=self._bearer(),
                limiter=self.limiter,
                sleep=self.sleep,
                ok_status=(200, 404),
            )
        elif resp.status_code == 401:
            resp.raise_for_status()
        remaining = resp.headers.get("X-Rate-Limit-Remaining")
        if remaining is not None:
            with contextlib.suppress(ValueError):
                self.remaining_credits = int(remaining)
                metrics.gauge(
                    "opensky_remaining_credits",
                    self.remaining_credits,
                    endpoint=path.strip("/").split("/")[0],
                )
        return resp

    def get_states(self, bbox: list[float] | None = None) -> tuple[int | None, pd.DataFrame]:
        params: dict[str, Any] = {}
        if bbox:
            params.update(dict(zip(["lamin", "lomin", "lamax", "lomax"], bbox, strict=True)))
        resp = self._get("/states/all", params)
        if resp.status_code == 404:
            return None, pd.DataFrame(columns=STATE_FIELDS)
        payload = resp.json() or {}
        return payload.get("time"), states_to_frame(payload)

    def get_flights(self, begin: datetime, end: datetime) -> pd.DataFrame:
        """All flights seen in [begin, end); windows larger than 2 h are split automatically."""
        frames = []
        cursor = begin
        while cursor < end:
            stop = min(cursor + MAX_FLIGHT_WINDOW, end)
            resp = self._get("/flights/all", {"begin": int(cursor.timestamp()), "end": int(stop.timestamp())})
            if resp.status_code == 200 and resp.content:
                frames.append(pd.DataFrame(resp.json() or [], columns=FLIGHT_FIELDS))
            cursor = stop
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=FLIGHT_FIELDS)


def states_to_frame(payload: dict[str, Any]) -> pd.DataFrame:
    rows = payload.get("states") or []
    # older responses have 17 fields (no category); pad so columns always line up
    rows = [list(r) + [None] * (len(STATE_FIELDS) - len(r)) for r in rows]
    df = pd.DataFrame(rows, columns=STATE_FIELDS)
    df["sensors"] = df["sensors"].astype("string")  # list or null; keep raw as text for Parquet
    df.insert(0, "snapshot_time", payload.get("time"))
    return df


def ingest_states(
    lake: Lake | None = None, settings: dict[str, Any] | None = None, client: OpenSkyClient | None = None
) -> IngestionResult:
    settings = settings or load_settings()
    if settings.get("streaming", {}).get("states_via_stream"):
        log.info("state vectors arrive through Kafka (streaming.states_via_stream); skipping poll")
        return IngestionResult("flight_states", 0, None, "kafka", {"skipped": "states_via_stream"})
    lake = lake or build_lake(settings)
    client = client or OpenSkyClient(settings)
    now = utcnow()
    snapshot_time, df = client.get_states(settings["sources"]["opensky"].get("bbox"))
    return write_bronze(
        lake,
        df,
        "flight_states",
        f"{client.cfg['base_url']}/states/all",
        now,
        {
            "snapshot_time": snapshot_time,
            "authenticated": client.authenticated,
            "remaining_credits": client.remaining_credits,
        },
    )


def ingest_flights(
    lake: Lake | None = None,
    settings: dict[str, Any] | None = None,
    client: OpenSkyClient | None = None,
    end: datetime | None = None,
) -> IngestionResult:
    """Pull completed flights for one window.

    OpenSky computes departure/arrival airports in a nightly batch, so by default we query a window
    that ended ``flights_lag_hours`` ago (default 24 h) to get airports filled in.
    """
    settings = settings or load_settings()
    lake = lake or build_lake(settings)
    client = client or OpenSkyClient(settings)
    cfg = settings["sources"]["opensky"]
    lag = timedelta(hours=cfg.get("flights_lag_hours", 24))
    window = timedelta(minutes=cfg.get("flights_window_minutes", 60))
    end = floor_hour(end or utcnow()) - lag
    begin = end - window
    df = client.get_flights(begin, end)
    return write_bronze(
        lake,
        df,
        "flight",
        f"{client.cfg['base_url']}/flights/all",
        utcnow(),
        {
            "window_begin": begin.isoformat(),
            "window_end": end.isoformat(),
            "authenticated": client.authenticated,
        },
    )


def ingest_aircraft_registry(
    lake: Lake | None = None, settings: dict[str, Any] | None = None, session: requests.Session | None = None
) -> IngestionResult:
    """Optional monthly pull of OpenSky's aircraft metadata (icao24 -> type/model/operator)."""
    from skyflow.ingestion.base import download_text, read_csv_as_strings

    settings = settings or load_settings()
    lake = lake or build_lake(settings)
    session = session or build_session(settings)
    url = settings["sources"]["opensky"]["aircraft_db_url"]
    text, used = download_text(session, [url], settings["http"])
    df = read_csv_as_strings(text, on_bad_lines="skip")
    keep = [
        c
        for c in [
            "icao24",
            "registration",
            "manufacturericao",
            "manufacturername",
            "model",
            "typecode",
            "icaoaircrafttype",
            "operator",
            "operatorcallsign",
            "operatoricao",
            "owner",
            "built",
        ]
        if c in df.columns
    ]
    return write_bronze(lake, df[keep], "aircraft_registry", used, utcnow())
