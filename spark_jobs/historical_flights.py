"""Spark backfill: bulk-load OpenSky historical flight lists into silver ``flights_history``.

Input: OpenSky's public "flightlist" CSV files (one per month, millions of rows each), e.g. the
"Crowdsourced air traffic data from the OpenSky Network 2019-2022" dataset on Zenodo:

    callsign,number,icao24,registration,typecode,origin,destination,firstseen,lastseen,day,
    latitude_1,longitude_1,altitude_1,latitude_2,longitude_2,altitude_2

Output: the same schema as silver ``flights`` (so dbt simply unions both), partitioned by
``event_date``, as Delta Lake (default, ACID MERGE on flight_id) or Parquet. ``flight_id`` uses the
same hash as the Python silver step, so a flight seen by both paths is deduplicated downstream.

    spark-submit --packages io.delta:delta-spark_2.13:4.4.1 historical_flights.py \\
        --input data/raw/opensky_history --output data/silver/flights_history [--format parquet]
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

INPUT_SCHEMA = T.StructType(
    [
        T.StructField("callsign", T.StringType()),
        T.StructField("number", T.StringType()),
        T.StructField("icao24", T.StringType()),
        T.StructField("registration", T.StringType()),
        T.StructField("typecode", T.StringType()),
        T.StructField("origin", T.StringType()),
        T.StructField("destination", T.StringType()),
        T.StructField("firstseen", T.StringType()),
        T.StructField("lastseen", T.StringType()),
        T.StructField("day", T.StringType()),
        T.StructField("latitude_1", T.DoubleType()),
        T.StructField("longitude_1", T.DoubleType()),
        T.StructField("altitude_1", T.DoubleType()),
        T.StructField("latitude_2", T.DoubleType()),
        T.StructField("longitude_2", T.DoubleType()),
        T.StructField("altitude_2", T.DoubleType()),
    ]
)


def build_session(fmt: str, master: str | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName("skyflow-historical-flights")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.shuffle.partitions", "64")
    )
    if master:
        builder = builder.master(master)
    if fmt == "delta":
        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        try:  # running under plain `python` with delta-spark pip installed
            from delta import configure_spark_with_delta_pip

            builder = configure_spark_with_delta_pip(builder)
        except ImportError:  # spark-submit --packages io.delta:delta-spark_2.13:<ver>
            pass
    return builder.getOrCreate()


def _clean_code(col: str):
    c = F.upper(F.trim(F.col(col)))
    return F.when((c == "") | c.isNull(), None).otherwise(c)


def transform(raw: DataFrame) -> DataFrame:
    """Raw flight list -> silver flights schema (dedupe + the same validity rules as silver)."""
    first = F.unix_timestamp(F.to_timestamp("firstseen"))
    last = F.unix_timestamp(F.to_timestamp("lastseen"))
    callsign = F.upper(F.trim(F.col("callsign")))
    df = (
        raw.withColumn("icao24", F.lower(F.trim("icao24")))
        .withColumn("first_unix", first.cast("double"))
        .withColumn("last_unix", last.cast("double"))
        .withColumn("callsign", F.when(callsign == "", None).otherwise(callsign))
        .select(
            # identical to skyflow.transformation.silver.stable_id(icao24, firstSeen as float)
            F.md5(F.format_string("%s|%.1f", F.col("icao24"), F.col("first_unix"))).alias("flight_id"),
            "icao24",
            "callsign",
            F.regexp_extract("callsign", r"^([A-Z]{3})[0-9]", 1).alias("airline_icao"),
            _clean_code("origin").alias("departure_airport_icao"),
            _clean_code("destination").alias("arrival_airport_icao"),
            F.timestamp_seconds("first_unix").alias("departure_ts"),
            F.timestamp_seconds("last_unix").alias("arrival_ts"),
            F.round((F.col("last_unix") - F.col("first_unix")) / 60, 1).alias("duration_minutes"),
        )
        .withColumn(
            "airline_icao", F.when(F.col("airline_icao") == "", None).otherwise(F.col("airline_icao"))
        )
        .where(F.col("icao24").isNotNull() & F.col("first_unix").isNotNull())
        .where(F.col("duration_minutes") > 0)
        .where(F.col("departure_airport_icao").isNotNull() | F.col("arrival_airport_icao").isNotNull())
        .dropDuplicates(["flight_id"])
        .withColumn("event_date", F.to_date("departure_ts"))
    )
    return df


def write(df: DataFrame, output: str, fmt: str, spark: SparkSession) -> None:
    if fmt == "delta":
        from delta.tables import DeltaTable

        if DeltaTable.isDeltaTable(spark, output):
            (
                DeltaTable.forPath(spark, output)
                .alias("t")
                .merge(df.alias("s"), "t.flight_id = s.flight_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
            return
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy(
            "event_date"
        ).save(output)
    else:
        # dynamic partition overwrite: re-running a month replaces only that month's partitions
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        df.write.mode("overwrite").partitionBy("event_date").parquet(output)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", required=True, help="file, directory or glob of flightlist CSV(.gz)")
    p.add_argument("--output", required=True)
    p.add_argument("--format", choices=["delta", "parquet"], default="delta")
    p.add_argument("--master", default=None, help="e.g. local[*]; default comes from spark-submit")
    a = p.parse_args(argv)
    spark = build_session(a.format, a.master)
    raw = spark.read.csv(a.input, header=True, schema=INPUT_SCHEMA, mode="DROPMALFORMED")
    out = transform(raw)
    write(out, a.output, a.format, spark)
    n = spark.read.format("delta" if a.format == "delta" else "parquet").load(a.output).count()
    print(f"flights_history now holds {n:,} flights at {a.output}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
