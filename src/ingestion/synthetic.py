"""Synthetic flight, state-vector, weather and aircraft-registry data in the exact bronze format of
OpenSky / NOAA, built on top of the *real* OurAirports + OpenFlights silver tables.

Use it for offline demos, CI and load tests when the live APIs are unreachable or rate limited.
Every row is tagged ``_source = synthetic://...`` so it can never be confused with real data, and
``skyflow purge-synthetic`` removes it.
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd
from skyflow.ingestion.base import IngestionResult, add_bronze_metadata
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake

log = get_logger(__name__)
SOURCE = "synthetic://skyflow-demo"
# share of daily departures per UTC hour (morning and evening banks)
HOURLY_PROFILE = np.array(
    [
        1,
        0.6,
        0.4,
        0.3,
        0.5,
        1.2,
        2.6,
        3.4,
        3.2,
        2.8,
        2.5,
        2.4,
        2.4,
        2.5,
        2.6,
        2.8,
        3.0,
        3.2,
        3.1,
        2.7,
        2.2,
        1.8,
        1.4,
        1.1,
    ]
)
HOURLY_PROFILE = HOURLY_PROFILE / HOURLY_PROFILE.sum()


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * np.arcsin(np.sqrt(a))


def _route_frame(lake: Lake) -> pd.DataFrame:
    routes = lake.read("silver", "routes")
    airports = lake.read("silver", "airports")
    airlines = lake.read("silver", "airlines")
    ap = airports[["airport_code", "icao_code", "latitude", "longitude", "airport_type"]]
    r = (
        routes[routes["stops"] == 0]
        .merge(ap.add_prefix("src_"), left_on="source_airport_code", right_on="src_airport_code")
        .merge(ap.add_prefix("dst_"), left_on="destination_airport_code", right_on="dst_airport_code")
        .merge(
            airlines[["airline_id", "icao_code"]].rename(columns={"icao_code": "airline_icao"}),
            on="airline_id",
            how="inner",
        )
    )
    r = r[r["src_icao_code"].notna() & r["dst_icao_code"].notna() & r["airline_icao"].notna()]
    r["distance_km"] = haversine_km(r.src_latitude, r.src_longitude, r.dst_latitude, r.dst_longitude)
    r = r[r["distance_km"] > 80].reset_index(drop=True)
    size = {"large_airport": 3.0, "medium_airport": 1.0}
    r["weight"] = r["src_airport_type"].map(size).fillna(0.3) * r["dst_airport_type"].map(size).fillna(0.3)
    return r


def _weather_for(stations: pd.DataFrame, day: datetime, rng: np.random.Generator) -> pd.DataFrame:
    rows = []
    for st in stations.itertuples(index=False):
        base_temp = 30 - abs(st.latitude) * 0.55 + rng.normal(0, 3)
        storm_hours = (
            set(rng.choice(24, size=rng.integers(0, 4), replace=False)) if rng.random() < 0.3 else set()
        )
        for hour in range(24):
            ts = day + timedelta(hours=hour, minutes=50)
            temp = base_temp + 6 * math.sin((hour - 9) / 24 * 2 * math.pi) + rng.normal(0, 1)
            storm = hour in storm_hours
            wspd = int(max(0, rng.gamma(2.0, 4.0) + (18 if storm else 0)))
            vis = round(float(np.clip(rng.normal(10, 1.5) - (6 if storm else 0), 0.25, 10)), 2)
            wx = (
                "+TSRA" if storm and rng.random() < 0.6 else ("-RA" if storm or rng.random() < 0.08 else None)
            )
            rows.append(
                {
                    "icaoId": st.icao_code,
                    "reportTime": ts.strftime("%Y-%m-%d %H:%M:%S"),
                    "obsTime": int(ts.timestamp()),
                    "temp": round(temp, 1),
                    "dewp": round(temp - rng.uniform(2, 12), 1),
                    "wdir": "VRB" if wspd < 3 else str(int(rng.integers(1, 37)) * 10),
                    "wspd": wspd,
                    "wgst": wspd + int(rng.integers(5, 15)) if wspd > 15 else None,
                    "visib": "10+" if vis >= 10 else str(vis),
                    "altim": round(float(rng.normal(1013, 7)), 1),
                    "slp": None,
                    "wxString": wx,
                    "precip": round(float(rng.uniform(0.01, 0.3)), 2) if wx else None,
                    "metarType": "METAR",
                    "rawOb": f"{st.icao_code} SYNTHETIC",
                    "lat": st.latitude,
                    "lon": st.longitude,
                    "elev": None,
                    "name": None,
                    "clouds": None,
                    "fltCat": "IFR" if vis < 3 else ("MVFR" if vis < 5 else "VFR"),
                }
            )
    return pd.DataFrame(rows)


def generate_day(
    lake: Lake,
    day: datetime,
    n_flights: int = 4000,
    seed: int = 42,
    snapshot_hours: tuple[int, ...] = (0, 4, 8, 12, 16, 20),
) -> dict[str, pd.DataFrame]:
    """Return bronze-shaped frames: flight, flight_states, weather, aircraft_registry."""
    rng = np.random.default_rng(seed + int(day.strftime("%Y%m%d")))
    routes = _route_frame(lake)
    picked = routes.sample(n=n_flights, replace=True, weights="weight", random_state=rng.integers(1e9))
    picked = picked.reset_index(drop=True)
    types = lake.read("silver", "aircraft_types")

    # fleets: each airline gets a pool of airframes; each airframe has a type from route equipment
    fleet: dict[str, list[tuple[str, str]]] = {}
    t = types.dropna(subset=["iata_type_code", "icao_type_code"])
    icao_by_iata = dict(zip(t["iata_type_code"], t["icao_type_code"], strict=True))
    registry_rows = []
    for airline, grp in picked.groupby("airline_icao"):
        equip = [e for eq in grp["equipment"].dropna() for e in str(eq).split()]
        type_codes = [icao_by_iata.get(e) for e in equip if icao_by_iata.get(e)] or ["A320"]
        frames = []
        for _ in range(max(2, int(len(grp) * 0.6))):
            hexid = f"{int(rng.integers(0, 0xFFFFFF)):06x}"
            tc = str(rng.choice(type_codes))
            frames.append((hexid, tc))
            registry_rows.append(
                {
                    "icao24": hexid,
                    "registration": f"SY-{hexid[:4].upper()}",
                    "typecode": tc,
                    "operatoricao": airline,
                    "model": None,
                    "manufacturername": None,
                    "operator": None,
                }
            )
        fleet[airline] = frames

    hours = rng.choice(24, size=n_flights, p=HOURLY_PROFILE)
    minutes = rng.integers(0, 60, size=n_flights)
    stations = (
        lake.read("silver", "airports").query("airport_type == 'large_airport'").dropna(subset=["icao_code"])
    )
    weather = _weather_for(stations, day, rng)
    wx_lookup = {
        (w["icaoId"], int((w["obsTime"] - day.timestamp()) // 3600)): w for w in weather.to_dict("records")
    }

    flights = []
    for i, r in enumerate(picked.itertuples(index=False)):
        dep = day + timedelta(hours=int(hours[i]), minutes=int(minutes[i]))
        cruise = rng.normal(820, 40)
        base_min = r.distance_km / cruise * 60 + 25
        w = wx_lookup.get((r.src_icao_code, int(hours[i])))
        weather_penalty = 0.0
        if w:
            weather_penalty += max(0, (w["wspd"] or 0) - 15) * 0.8
            weather_penalty += 25 if str(w["wxString"]).startswith("+TS") else 0
            weather_penalty += 10 if w["fltCat"] == "IFR" else 0
        duration = max(20, base_min + rng.gamma(1.5, 6) + weather_penalty)
        arr = dep + timedelta(minutes=float(duration))
        hexid, _ = fleet[r.airline_icao][int(rng.integers(0, len(fleet[r.airline_icao])))]
        flights.append(
            {
                "icao24": hexid,
                "firstSeen": int(dep.timestamp()),
                "estDepartureAirport": r.src_icao_code,
                "lastSeen": int(arr.timestamp()),
                "estArrivalAirport": r.dst_icao_code,
                "callsign": f"{r.airline_icao}{int(rng.integers(1, 9999))}".ljust(8),
                "estDepartureAirportHorizDistance": int(rng.integers(100, 3000)),
                "estDepartureAirportVertDistance": int(rng.integers(10, 200)),
                "estArrivalAirportHorizDistance": int(rng.integers(100, 3000)),
                "estArrivalAirportVertDistance": int(rng.integers(10, 200)),
                "departureAirportCandidatesCount": 0,
                "arrivalAirportCandidatesCount": 0,
                "x_lat1": r.src_latitude,
                "x_lon1": r.src_longitude,
                "x_lat2": r.dst_latitude,
                "x_lon2": r.dst_longitude,
                "x_country": r.airline_icao,
            }
        )
    fdf = pd.DataFrame(flights)

    states = []
    for h in snapshot_hours:
        t = day + timedelta(hours=h)
        ts = int(t.timestamp())
        active = fdf[(fdf.firstSeen <= ts) & (fdf.lastSeen > ts)]
        for f in active.itertuples(index=False):
            frac = (ts - f.firstSeen) / max(f.lastSeen - f.firstSeen, 1)
            lat = f.x_lat1 + (f.x_lat2 - f.x_lat1) * frac
            lon = f.x_lon1 + (f.x_lon2 - f.x_lon1) * frac
            climb = min(frac, 1 - frac) * 8
            alt = float(np.clip(climb, 0, 1) * rng.normal(10800, 600))
            vel = float(np.clip(climb, 0.25, 1) * rng.normal(235, 15))
            heading = (math.degrees(math.atan2(f.x_lon2 - f.x_lon1, f.x_lat2 - f.x_lat1)) + 360) % 360
            states.append(
                [
                    ts,
                    f.icao24,
                    f.callsign,
                    "Synthetic",
                    ts - 2,
                    ts - 1,
                    lon,
                    lat,
                    round(alt, 1),
                    False,
                    round(vel, 2),
                    round(heading, 1),
                    round(float(rng.normal(0, 2)), 2),
                    None,
                    round(alt + 120, 1),
                    None,
                    False,
                    0,
                    3,
                ]
            )
    from skyflow.ingestion.opensky import STATE_FIELDS

    sdf = pd.DataFrame(states, columns=["snapshot_time"] + STATE_FIELDS)
    fdf = fdf[[c for c in fdf.columns if not c.startswith("x_")]]
    return {
        "flight": fdf,
        "flight_states": sdf,
        "weather": weather,
        "aircraft_registry": pd.DataFrame(registry_rows),
    }


def write_synthetic(
    lake: Lake, start: datetime, days: int = 7, flights_per_day: int = 4000, seed: int = 42
) -> list[IngestionResult]:
    results = []
    registry = []
    for d in range(days):
        day = (start + timedelta(days=d)).replace(hour=0, minute=0, second=0, microsecond=0)
        frames = generate_day(lake, day, flights_per_day, seed)
        registry.append(frames.pop("aircraft_registry"))
        for dataset, df in frames.items():
            stamped = add_bronze_metadata(df, f"{SOURCE}/{dataset}", day + timedelta(hours=23, minutes=59))
            path = lake.write(
                stamped,
                "bronze",
                dataset,
                partition_ts=day,
                mode="append",
                basename=f"{dataset}_synthetic.parquet",
            )
            results.append(IngestionResult(dataset, len(df), path, SOURCE))
    reg = pd.concat(registry).drop_duplicates("icao24")
    stamped = add_bronze_metadata(reg, f"{SOURCE}/aircraft_registry", start)
    path = lake.write(
        stamped,
        "bronze",
        "aircraft_registry",
        partition_ts=start,
        mode="append",
        basename="aircraft_registry_synthetic.parquet",
    )
    results.append(IngestionResult("aircraft_registry", len(reg), path, SOURCE))
    return results


def describe() -> dict[str, Any]:
    return {"source": SOURCE, "note": "synthetic data built on real airports/routes; not real traffic"}
