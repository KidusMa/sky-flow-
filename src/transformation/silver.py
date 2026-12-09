"""Bronze -> Silver: clean, normalise, validate-by-filter and standardise every dataset.

Each entity has two steps:

* ``standardize_<entity>``: rename, cast and convert units. No rows are dropped. Validation (Great
  Expectations) runs on this output, so it sees exactly what bronze delivered but with real types.
* ``clean_<entity>``: drop duplicates and invalid rows. Rejected rows are returned with a
  ``reject_reason`` so they can be written to the quarantine area instead of silently disappearing.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd
from skyflow.transformation.codes import AirportResolver
from skyflow.utils import metrics
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake

log = get_logger(__name__)

FT_TO_M = 0.3048
KT_TO_MS = 0.514444
SM_TO_M = 1609.344
IN_TO_MM = 25.4
NULL_TOKENS = {"", "\\N", "N/A", "-", "null", "NULL", "None"}
CALLSIGN_AIRLINE = re.compile(r"^([A-Z]{3})\d")


@dataclass
class CleanResult:
    clean: pd.DataFrame
    rejected: pd.DataFrame = field(default_factory=pd.DataFrame)


# --------------------------------------------------------------------------- helpers
def nullify(s: pd.Series) -> pd.Series:
    s = s.astype("string").str.strip()
    return s.mask(s.isin(NULL_TOKENS))


def to_num(s: pd.Series) -> pd.Series:
    out = pd.to_numeric(nullify(s) if s.dtype == object or str(s.dtype) == "string" else s, errors="coerce")
    return out.astype("float64")  # one numeric type everywhere keeps Parquet partitions compatible


def feet_to_meters(ft: pd.Series) -> pd.Series:
    return (to_num(ft) * FT_TO_M).round(1)


def valid_coordinates(lat: pd.Series, lon: pd.Series) -> pd.Series:
    return (
        lat.between(-90, 90) & lon.between(-180, 180) & lat.notna() & lon.notna() & ~((lat == 0) & (lon == 0))
    )


def _split(df: pd.DataFrame, rules: dict[str, pd.Series]) -> CleanResult:
    """Apply boolean 'bad row' rules in order; first matching rule becomes the reject reason."""
    reason = pd.Series(pd.NA, index=df.index, dtype="string")
    for name, bad in rules.items():
        reason = reason.mask(reason.isna() & bad.fillna(False).astype(bool), name)
    rejected = df[reason.notna()].assign(reject_reason=reason[reason.notna()])
    return CleanResult(df[reason.isna()].reset_index(drop=True), rejected.reset_index(drop=True))


def stable_id(*parts: Any) -> str:
    return hashlib.md5("|".join(str(p) for p in parts).encode()).hexdigest()


# --------------------------------------------------------------------------- countries
def standardize_countries(bronze: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "country_code": nullify(bronze["code"]).str.upper(),
            "country_name": nullify(bronze["name"]),
            "continent_code": nullify(bronze["continent"]).str.upper(),
        }
    )


def clean_countries(df: pd.DataFrame) -> CleanResult:
    return _split(
        df,
        {
            "null_country_code": df["country_code"].isna(),
            "duplicate": df.duplicated("country_code"),
        },
    )


# --------------------------------------------------------------------------- airports
def standardize_airports(bronze: pd.DataFrame) -> pd.DataFrame:
    icao = nullify(bronze.get("icao_code", pd.Series(index=bronze.index, dtype="string"))).str.upper()
    gps = nullify(bronze["gps_code"]).str.upper()
    ident = nullify(bronze["ident"]).str.upper()
    four = re.compile(r"^[A-Z]{4}$")
    icao = icao.fillna(gps.where(gps.str.match(four).fillna(False)))
    icao = icao.fillna(ident.where(ident.str.match(four).fillna(False)))
    iata = nullify(bronze["iata_code"]).str.upper()
    iata = iata.where(iata.str.match(r"^[A-Z0-9]{3}$").fillna(False))
    return pd.DataFrame(
        {
            "airport_id": to_num(bronze["id"]).astype("Int64"),
            "airport_code": iata.fillna(icao).fillna(ident),
            "ident": ident,
            "icao_code": icao,
            "iata_code": iata,
            "gps_code": gps,
            "name": nullify(bronze["name"]),
            "airport_type": nullify(bronze["type"]),
            "latitude": to_num(bronze["latitude_deg"]),
            "longitude": to_num(bronze["longitude_deg"]),
            "elevation_ft": to_num(bronze["elevation_ft"]),
            "elevation_m": feet_to_meters(bronze["elevation_ft"]),
            "continent_code": nullify(bronze["continent"]).str.upper(),
            "country_code": nullify(bronze["iso_country"]).str.upper(),
            "region_code": nullify(bronze["iso_region"]),
            "municipality": nullify(bronze["municipality"]),
            "has_scheduled_service": nullify(bronze["scheduled_service"]).eq("yes"),
            "keywords": nullify(bronze["keywords"]),
        }
    )


def clean_airports(df: pd.DataFrame, known_countries: set[str] | None = None) -> CleanResult:
    rules = {
        "missing_airport_identity": df["ident"].isna() | df["name"].isna(),
        "invalid_coordinates": ~valid_coordinates(df["latitude"], df["longitude"]),
        "duplicate": df.duplicated("ident"),
    }
    if known_countries:
        rules["unknown_country"] = ~df["country_code"].isin(known_countries)
    res = _split(df, rules)
    return CleanResult(assign_unique_codes(res.clean), res.rejected)


def assign_unique_codes(df: pd.DataFrame) -> pd.DataFrame:
    """Give every airport a unique canonical ``airport_code``.

    Busier airports claim codes first (large > medium > others); each takes the first free code
    from IATA -> ICAO -> ident, falling back to ``OA<id>``. So "GIG" stays Rio, not a ranch strip.
    """
    rank = df["airport_type"].map({"large_airport": 0, "medium_airport": 1}).fillna(2)
    order = df.assign(rank_=rank).sort_values(["rank_", "airport_id"]).index
    used: set[str] = set()
    codes = pd.Series(index=df.index, dtype="string")
    iata, icao, ident, ids = df["iata_code"], df["icao_code"], df["ident"], df["airport_id"]
    for i in order:
        for cand in (iata.at[i], icao.at[i], ident.at[i], f"OA{ids.at[i]}"):
            if isinstance(cand, str) and cand and cand not in used:
                used.add(cand)
                codes.at[i] = cand
                break
    out = df.copy()
    out["airport_code"] = codes
    return out


# --------------------------------------------------------------------------- airlines
def standardize_airlines(bronze: pd.DataFrame) -> pd.DataFrame:
    icao = nullify(bronze["icao"]).str.upper()
    iata = nullify(bronze["iata"]).str.upper()
    return pd.DataFrame(
        {
            "airline_id": to_num(bronze["airline_id"]).astype("Int64"),
            "airline_name": nullify(bronze["name"]),
            "alias": nullify(bronze["alias"]),
            "iata_code": iata.where(iata.str.match(r"^[A-Z0-9]{2}$").fillna(False)),
            "icao_code": icao.where(icao.str.match(r"^[A-Z]{3}$").fillna(False)),
            "callsign": nullify(bronze["callsign"]),
            "country_name": nullify(bronze["country"]),
            "is_active": nullify(bronze["active"]).eq("Y"),
        }
    )


def clean_airlines(df: pd.DataFrame) -> CleanResult:
    # prefer the active record when an ICAO code appears twice
    df = df.sort_values(["is_active", "airline_id"], ascending=[False, True]).reset_index(drop=True)
    return _split(
        df,
        {
            "null_airline": df["airline_id"].isna() | df["airline_name"].isna() | (df["airline_id"] <= 0),
            "no_airline_code": df["iata_code"].isna() & df["icao_code"].isna(),
            "duplicate_icao": df["icao_code"].notna() & df.duplicated("icao_code"),
        },
    )


# --------------------------------------------------------------------------- aircraft types
def standardize_aircraft_types(bronze: pd.DataFrame) -> pd.DataFrame:
    name = nullify(bronze["name"])
    return pd.DataFrame(
        {
            "aircraft_type_name": name,
            "manufacturer": name.str.split(" ").str[0],
            "iata_type_code": nullify(bronze["iata"]).str.upper(),
            "icao_type_code": nullify(bronze["icao"]).str.upper(),
        }
    )


def clean_aircraft_types(df: pd.DataFrame) -> CleanResult:
    return _split(
        df,
        {
            "null_name": df["aircraft_type_name"].isna(),
            "no_type_code": df["iata_type_code"].isna() & df["icao_type_code"].isna(),
            "duplicate": df.duplicated(["iata_type_code", "icao_type_code"]),
        },
    )


def standardize_aircraft_registry(bronze: pd.DataFrame) -> pd.DataFrame:
    def col(c: str) -> pd.Series:
        return nullify(bronze[c]) if c in bronze else pd.Series(pd.NA, index=bronze.index, dtype="string")

    return pd.DataFrame(
        {
            "icao24": col("icao24").str.lower(),
            "registration": col("registration"),
            "icao_type_code": col("typecode").str.upper(),
            "manufacturer": col("manufacturername"),
            "model": col("model"),
            "operator": col("operator"),
            "operator_icao": col("operatoricao").str.upper(),
            "built": col("built"),
        }
    )


def clean_aircraft_registry(df: pd.DataFrame) -> CleanResult:
    return _split(
        df,
        {
            "null_icao24": df["icao24"].isna() | ~df["icao24"].str.match(r"^[0-9a-f]{6}$").fillna(False),
            "duplicate": df.duplicated("icao24"),
        },
    )


# --------------------------------------------------------------------------- routes
def standardize_routes(bronze: pd.DataFrame, resolver: AirportResolver) -> pd.DataFrame:
    src_raw, dst_raw = nullify(bronze["source_airport"]), nullify(bronze["destination_airport"])
    return pd.DataFrame(
        {
            "airline_code": nullify(bronze["airline"]).str.upper(),
            "airline_id": to_num(bronze["airline_id"]).astype("Int64"),
            "source_airport_raw": src_raw,
            "destination_airport_raw": dst_raw,
            "source_airport_code": resolver.resolve_series(src_raw),
            "destination_airport_code": resolver.resolve_series(dst_raw),
            "is_codeshare": nullify(bronze["codeshare"]).eq("Y"),
            "stops": to_num(bronze["stops"]).fillna(0).astype("Int64"),
            "equipment": nullify(bronze["equipment"]),
        }
    )


def clean_routes(df: pd.DataFrame) -> CleanResult:
    res = _split(
        df,
        {
            "null_airline": df["airline_id"].isna() & df["airline_code"].isna(),
            "missing_airport": df["source_airport_code"].isna() | df["destination_airport_code"].isna(),
            "same_origin_destination": df["source_airport_code"] == df["destination_airport_code"],
            "duplicate": df.duplicated(
                ["airline_code", "source_airport_code", "destination_airport_code", "is_codeshare"]
            ),
        },
    )
    c = res.clean
    c.insert(
        0,
        "route_id",
        [
            stable_id(a, s, d)
            for a, s, d in zip(
                c["airline_code"], c["source_airport_code"], c["destination_airport_code"], strict=True
            )
        ],
    )
    c = c.drop_duplicates("route_id").reset_index(drop=True)
    return CleanResult(c, res.rejected)


# --------------------------------------------------------------------------- flight states
def standardize_flight_states(bronze: pd.DataFrame) -> pd.DataFrame:
    snap = to_num(bronze["snapshot_time"]).fillna(to_num(bronze["last_contact"]))
    velocity = to_num(bronze["velocity"])
    return pd.DataFrame(
        {
            "snapshot_ts": pd.to_datetime(snap, unit="s", utc=True),
            "icao24": nullify(bronze["icao24"]).str.lower(),
            "callsign": nullify(bronze["callsign"]).str.upper(),
            "origin_country": nullify(bronze["origin_country"]),
            "last_contact_ts": pd.to_datetime(to_num(bronze["last_contact"]), unit="s", utc=True),
            "latitude": to_num(bronze["latitude"]),
            "longitude": to_num(bronze["longitude"]),
            "baro_altitude_m": to_num(bronze["baro_altitude"]),
            "geo_altitude_m": to_num(bronze["geo_altitude"]),
            "on_ground": bronze["on_ground"].astype("boolean"),
            "velocity_ms": velocity,
            "velocity_kmh": (velocity * 3.6).round(1),
            "heading_deg": to_num(bronze["true_track"]),
            "vertical_rate_ms": to_num(bronze["vertical_rate"]),
            "squawk": nullify(bronze["squawk"]),
            "position_source": to_num(bronze["position_source"]).astype("Int64"),
            "aircraft_category": to_num(bronze["category"]).astype("Int64"),
        }
    )


def clean_flight_states(df: pd.DataFrame) -> CleanResult:
    airborne = df["on_ground"].fillna(False) == False  # noqa: E712
    return _split(
        df,
        {
            "null_icao24": df["icao24"].isna(),
            "invalid_coordinates": ~valid_coordinates(df["latitude"], df["longitude"]),
            "invalid_speed": airborne & ~(df["velocity_ms"] > 0),
            "invalid_altitude": airborne & ~(df["baro_altitude_m"].fillna(df["geo_altitude_m"]) > 0),
            "duplicate": df.duplicated(["icao24", "snapshot_ts"]),
        },
    )


# --------------------------------------------------------------------------- flights
def airline_from_callsign(callsign: pd.Series) -> pd.Series:
    return callsign.str.extract(CALLSIGN_AIRLINE, expand=False)


def standardize_flights(bronze: pd.DataFrame) -> pd.DataFrame:
    icao24 = nullify(bronze["icao24"]).str.lower()
    first, last = to_num(bronze["firstSeen"]), to_num(bronze["lastSeen"])
    callsign = nullify(bronze["callsign"]).str.upper()
    return pd.DataFrame(
        {
            "flight_id": pd.Series(
                [stable_id(i, f) for i, f in zip(icao24, first, strict=True)],
                index=bronze.index,
                dtype="string",
            ),
            "icao24": icao24,
            "callsign": callsign,
            "airline_icao": airline_from_callsign(callsign),
            "departure_airport_icao": nullify(bronze["estDepartureAirport"]).str.upper(),
            "arrival_airport_icao": nullify(bronze["estArrivalAirport"]).str.upper(),
            "departure_ts": pd.to_datetime(first, unit="s", utc=True),
            "arrival_ts": pd.to_datetime(last, unit="s", utc=True),
            "duration_minutes": ((last - first) / 60).round(1),
        }
    )


def clean_flights(df: pd.DataFrame, known_airports: set[str] | None = None) -> CleanResult:
    df = df.copy()
    if known_airports is not None:  # unknown airport codes are nulled, not trusted
        for col in ("departure_airport_icao", "arrival_airport_icao"):
            df[col] = df[col].where(df[col].isin(known_airports))
    return _split(
        df,
        {
            "null_icao24": df["icao24"].isna(),
            "invalid_duration": ~(df["duration_minutes"] > 0),
            "missing_airports": df["departure_airport_icao"].isna() & df["arrival_airport_icao"].isna(),
            "duplicate": df.duplicated("flight_id"),
        },
    )


# --------------------------------------------------------------------------- weather
def _visibility(v: pd.Series) -> pd.Series:
    s = nullify(v).str.replace("+", "", regex=False)
    return pd.to_numeric(s, errors="coerce")


def standardize_weather(bronze: pd.DataFrame) -> pd.DataFrame:
    wx = nullify(bronze["wxString"]).fillna("")
    wdir_raw = nullify(bronze["wdir"])
    wspd = to_num(bronze["wspd"])
    vis = _visibility(bronze["visib"])
    precip_in = to_num(bronze["precip"])
    obs = to_num(bronze["obsTime"])
    observed = pd.to_datetime(obs, unit="s", utc=True)
    if observed.isna().any():
        observed = observed.fillna(pd.to_datetime(bronze["reportTime"], utc=True, errors="coerce"))
    return pd.DataFrame(
        {
            "station_icao": nullify(bronze["icaoId"]).str.upper(),
            "observed_at": observed,
            "temperature_c": to_num(bronze["temp"]),
            "dewpoint_c": to_num(bronze["dewp"]),
            "wind_direction_deg": pd.to_numeric(wdir_raw, errors="coerce"),
            "wind_variable": wdir_raw.eq("VRB").fillna(False).astype("boolean"),
            "wind_speed_kt": wspd,
            "wind_speed_ms": (wspd * KT_TO_MS).round(2),
            "wind_gust_kt": to_num(bronze["wgst"]),
            "visibility_sm": vis,
            "visibility_m": (vis * SM_TO_M).round(0),
            "pressure_hpa": to_num(bronze["altim"]),
            "precip_mm": (precip_in * IN_TO_MM).round(2),
            "is_raining": wx.str.contains(r"RA|DZ|SH", regex=True),
            "is_snowing": wx.str.contains(r"SN|SG|PL", regex=True),
            "has_thunderstorm": wx.str.contains("TS", regex=False),
            "has_fog": wx.str.contains(r"FG|BR", regex=True),
            "weather_string": nullify(bronze["wxString"]),
            "flight_category": nullify(bronze["fltCat"]),
            "metar_type": nullify(bronze["metarType"]),
            "raw_observation": nullify(bronze["rawOb"]),
        }
    )


def clean_weather(df: pd.DataFrame) -> CleanResult:
    return _split(
        df,
        {
            "null_station": df["station_icao"].isna(),
            "null_observation_time": df["observed_at"].isna(),
            "implausible_temperature": ~df["temperature_c"].between(-90, 60) & df["temperature_c"].notna(),
            "negative_wind": df["wind_speed_kt"] < 0,
            "duplicate": df.duplicated(["station_icao", "observed_at"]),
        },
    )


# --------------------------------------------------------------------------- orchestration
REFERENCE = ["countries", "airports", "airlines", "aircraft_types", "aircraft_registry", "routes"]
EVENTS = ["flight_states", "flights", "weather"]
BRONZE_SOURCE = {
    "countries": "country",
    "airports": "airport",
    "airlines": "airline",
    "aircraft_types": "aircraft",
    "aircraft_registry": "aircraft_registry",
    "routes": "routes",
    "flight_states": "flight_states",
    "flights": "flight",
    "weather": "weather",
}


def standardize(
    entity: str, bronze: pd.DataFrame, lake: Lake | None = None, resolver: AirportResolver | None = None
) -> pd.DataFrame:
    if entity == "routes":
        if resolver is None:
            resolver = AirportResolver(lake.read("silver", "airports"))
        return standardize_routes(bronze, resolver)
    return globals()[f"standardize_{entity}"](bronze)


MERGE_KEYS = {
    "flights": ["flight_id"],
    "flight_states": ["icao24", "snapshot_ts"],
    "weather": ["station_icao", "observed_at"],
}
EVENT_TIME = {"flights": "departure_ts", "flight_states": "snapshot_ts", "weather": "observed_at"}


def _write(lake: Lake, entity: str, res: CleanResult, partition_ts: datetime | None) -> dict[str, Any]:
    if lake.table_format == "delta":
        if entity in MERGE_KEYS:  # events: idempotent upsert, partitioned by event date
            df = res.clean.assign(event_date=pd.to_datetime(res.clean[EVENT_TIME[entity]], utc=True).dt.date)
            lake.write_delta(df, "silver", entity, merge_keys=MERGE_KEYS[entity], partition_by=["event_date"])
        else:  # reference: atomic replace, previous versions kept for time travel
            lake.write_delta(res.clean, "silver", entity)
    elif partition_ts is None:
        lake.write(res.clean, "silver", entity, mode="overwrite", basename=f"{entity}.parquet")
    else:
        # one file per day; overwriting the day partition keeps re-runs idempotent
        lake.write(
            res.clean,
            "silver",
            entity,
            partition_ts=partition_ts,
            mode="overwrite",
            basename=f"{entity}_{partition_ts:%Y%m%d}.parquet",
        )
    if not res.rejected.empty:
        rej = res.rejected.astype(
            {c: "string" for c in res.rejected.columns if res.rejected[c].dtype == object}
        )
        lake.write(
            rej,
            "quarantine",
            entity,
            partition_ts=partition_ts or datetime.now(),
            mode="overwrite",
            basename=f"{entity}_rejected.parquet",
        )
    reasons = res.rejected["reject_reason"].value_counts().to_dict() if not res.rejected.empty else {}
    metrics.gauge("silver_rows", len(res.clean), entity=entity)
    for reason, n in reasons.items():
        metrics.incr("rows_rejected", n, entity=entity, reason=reason)
    log.info("silver %s: %d clean, %d rejected %s", entity, len(res.clean), len(res.rejected), reasons)
    return {
        "entity": entity,
        "clean_rows": len(res.clean),
        "rejected_rows": len(res.rejected),
        "reject_reasons": reasons,
    }


# Bronze column lists used to materialise empty, correctly typed silver tables, so downstream SQL
# (dbt) always finds every source even before a connector has produced data.
def _bronze_columns() -> dict[str, list[str]]:
    from skyflow.ingestion.noaa_weather import METAR_FIELDS
    from skyflow.ingestion.opensky import FLIGHT_FIELDS, STATE_FIELDS

    return {
        "aircraft_registry": [
            "icao24",
            "registration",
            "typecode",
            "manufacturername",
            "model",
            "operator",
            "operatoricao",
            "built",
        ],
        "flight_states": ["snapshot_time", *STATE_FIELDS],
        "flights": FLIGHT_FIELDS,
        "weather": METAR_FIELDS,
    }


def ensure_silver_schemas(lake: Lake) -> list[str]:
    created = []
    for entity, cols in _bronze_columns().items():
        if lake.exists("silver", entity):
            continue
        empty = pd.DataFrame({c: pd.Series(dtype="string") for c in cols})
        if entity == "flight_states":
            empty["on_ground"] = pd.Series(dtype="boolean")
        std = standardize(entity, empty)
        if lake.table_format == "delta":
            _write(lake, entity, CleanResult(std), None)
        else:
            lake.write(std, "silver", entity, basename="_empty_schema.parquet")
        created.append(entity)
    # Spark backfill target (same schema as silver flights); empty until a backfill runs
    if not lake.exists("silver", "flights_history"):
        empty = silver_flights_schema()
        if lake.table_format == "delta":
            lake.write_delta(
                empty.assign(event_date=pd.Series(dtype="object")),
                "silver",
                "flights_history",
                partition_by=["event_date"],
            )
        else:
            lake.write(empty, "silver", "flights_history", basename="_empty_schema.parquet")
        created.append("flights_history")
    return created


def silver_flights_schema() -> pd.DataFrame:
    from skyflow.ingestion.opensky import FLIGHT_FIELDS

    return standardize_flights(pd.DataFrame({c: pd.Series(dtype="string") for c in FLIGHT_FIELDS}))


def build_reference(lake: Lake) -> list[dict[str, Any]]:
    """Rebuild all reference (dimension-like) silver tables from the latest bronze snapshot."""
    out = []
    countries = clean_countries(
        standardize_countries(lake.read("bronze", "country", latest_snapshot_only=True))
    )
    out.append(_write(lake, "countries", countries, None))
    known_countries = set(countries.clean["country_code"])

    airports = clean_airports(
        standardize_airports(lake.read("bronze", "airport", latest_snapshot_only=True)), known_countries
    )
    out.append(_write(lake, "airports", airports, None))

    out.append(
        _write(
            lake,
            "airlines",
            clean_airlines(standardize_airlines(lake.read("bronze", "airline", latest_snapshot_only=True))),
            None,
        )
    )
    out.append(
        _write(
            lake,
            "aircraft_types",
            clean_aircraft_types(
                standardize_aircraft_types(lake.read("bronze", "aircraft", latest_snapshot_only=True))
            ),
            None,
        )
    )
    if lake.exists("bronze", "aircraft_registry"):
        out.append(
            _write(
                lake,
                "aircraft_registry",
                clean_aircraft_registry(
                    standardize_aircraft_registry(
                        lake.read("bronze", "aircraft_registry", latest_snapshot_only=True)
                    )
                ),
                None,
            )
        )

    resolver = AirportResolver(airports.clean)
    routes = clean_routes(
        standardize_routes(lake.read("bronze", "routes", latest_snapshot_only=True), resolver)
    )
    out.append(_write(lake, "routes", routes, None))
    return out


def build_events(lake: Lake, day: datetime) -> list[dict[str, Any]]:
    """Rebuild one day of event data (states, flights, weather) from bronze. Idempotent per day."""
    out = []
    airports = lake.read("silver", "airports")
    known_icao = set(airports["icao_code"].dropna()) | set(airports["ident"].dropna())
    for entity in EVENTS:
        bronze = lake.read("bronze", BRONZE_SOURCE[entity], since=day, until=day)
        if bronze.empty:
            log.info("no bronze %s for %s", entity, day.date())
            continue
        std = standardize(entity, bronze)
        res = clean_flights(std, known_icao) if entity == "flights" else globals()[f"clean_{entity}"](std)
        out.append(_write(lake, entity, res, day))
    return out
