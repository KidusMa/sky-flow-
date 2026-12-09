"""Write a synthetic OpenSky-format flight list (for trying the Spark job without the real dataset).

python spark_jobs/make_sample_flightlist.py --rows 2000000 --out data/raw/opensky_history
"""

import argparse
import gzip
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

AIRPORTS = [
    "KATL",
    "EGLL",
    "LFPG",
    "EDDF",
    "OMDB",
    "HAAB",
    "HKJK",
    "KJFK",
    "KLAX",
    "RJTT",
    "ZBAA",
    "YSSY",
    "EHAM",
    "LEMD",
    "VIDP",
    "SBGR",
    "FAOR",
    "CYYZ",
    "WSSS",
    "LTFM",
]
AIRLINES = ["DAL", "BAW", "AFR", "DLH", "UAE", "ETH", "KQA", "AAL", "UAL", "JAL", "CCA", "QFA"]
TYPES = ["A320", "B738", "A321", "B77W", "A359", "B789", "E190", "A388"]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rows", type=int, default=200_000)
    p.add_argument("--out", default="data/raw/opensky_history")
    p.add_argument("--start", default="2022-06-01")
    a = p.parse_args()
    rnd = random.Random(7)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    start = datetime.fromisoformat(a.start).replace(tzinfo=UTC)
    path = out / f"flightlist_{start:%Y%m%d}_synthetic.csv.gz"
    with gzip.open(path, "wt") as fh:
        fh.write(
            "callsign,number,icao24,registration,typecode,origin,destination,firstseen,lastseen,day,"
            "latitude_1,longitude_1,altitude_1,latitude_2,longitude_2,altitude_2\n"
        )
        for i in range(a.rows):
            dep = start + timedelta(seconds=rnd.randint(0, 30 * 86400))
            arr = dep + timedelta(minutes=rnd.randint(45, 800))
            o, d = rnd.sample(AIRPORTS, 2)
            if i % 50 == 0:
                o = ""  # some flights miss an airport, like the real data
            icao24 = f"{rnd.randint(0, 0xFFFFF):06x}"
            fh.write(
                f"{rnd.choice(AIRLINES)}{rnd.randint(1, 9999)},,{icao24},,{rnd.choice(TYPES)},{o},{d},"
                f"{dep:%Y-%m-%d %H:%M:%S}+00:00,{arr:%Y-%m-%d %H:%M:%S}+00:00,{dep:%Y-%m-%d} 00:00:00+00:00,"
                f",,,,,\n"
            )
    print(f"wrote {a.rows:,} rows to {path}")


if __name__ == "__main__":
    main()
