"""Airport code normalisation: map any IATA / ICAO / GPS code or common name to one canonical code.

Example: "Bole", "ADD" and "HAAB" all resolve to ``ADD`` (IATA preferred, ICAO as fallback).
"""

from __future__ import annotations

import re
from collections import defaultdict

import pandas as pd

_SUFFIXES = re.compile(
    r"\b(international|intl|regional|municipal|domestic|airport|airfield|aerodrome|air base|airbase)\b",
    re.IGNORECASE,
)
_NON_ALNUM = re.compile(r"[^a-z0-9 ]+")
PRIORITY = {"large_airport": 0, "medium_airport": 1, "small_airport": 2}


def normalise_name(name: str | None) -> str | None:
    if not name or not isinstance(name, str):
        return None
    s = _SUFFIXES.sub(" ", name.lower())
    s = " ".join(_NON_ALNUM.sub(" ", s).split())
    return s or None


class AirportResolver:
    """Built from silver airports (columns: airport_code, iata_code, icao_code, ident, gps_code,
    name, keywords, airport_type)."""

    def __init__(self, airports: pd.DataFrame):
        self.code_map: dict[str, str] = {}
        alias_candidates: dict[str, set[tuple[int, str]]] = defaultdict(set)
        ranked = airports.assign(rank_=airports["airport_type"].map(PRIORITY).fillna(9))
        # lower rank wins for duplicate codes: iterate worst-first so best overwrites
        for row in ranked.sort_values("rank_", ascending=False).itertuples(index=False):
            canon = row.airport_code
            for code in (row.gps_code, row.ident, row.icao_code, row.iata_code):  # IATA written last
                if isinstance(code, str) and code:
                    self.code_map[code.upper()] = canon
            names = [row.name] + (str(row.keywords).split(",") if isinstance(row.keywords, str) else [])
            city = getattr(row, "municipality", None)
            if row.rank_ <= 1 and isinstance(city, str) and isinstance(row.name, str):
                # "London Heathrow Airport" is also known simply as "Heathrow"
                names.append(re.sub(re.escape(city), " ", row.name, flags=re.IGNORECASE))
            for n in names:
                key = normalise_name(n)
                if key:
                    alias_candidates[key].add((int(row.rank_), canon))
        self.alias_map: dict[str, str] = {}
        for key, cands in alias_candidates.items():
            best = min(r for r, _ in cands)
            winners = {c for r, c in cands if r == best}
            if len(winners) == 1:  # ambiguous names are left unresolved on purpose
                self.alias_map[key] = winners.pop()

    def resolve(self, value: str | None) -> str | None:
        if value is None or (isinstance(value, float) and pd.isna(value)):
            return None
        v = str(value).strip()
        if not v or v in {"\\N", "-"}:
            return None
        hit = self.code_map.get(v.upper())
        if hit:
            return hit
        return self.alias_map.get(normalise_name(v) or "")

    def resolve_series(self, s: pd.Series) -> pd.Series:
        uniques = {v: self.resolve(v) for v in s.dropna().unique()}
        return s.map(uniques)
