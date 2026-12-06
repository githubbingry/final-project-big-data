"""Ekstrak kolom katalog ke Parquet dan terapkan cakupan wilayah studi."""

import argparse
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

from gempa.source import FILENAME, FIELDS, REGION, write_json


def spark_session():
    java_home = os.environ.get("JAVA_HOME")
    if java_home and not (Path(java_home) / "bin" / ("java.exe" if os.name == "nt" else "java")).is_file():
        raise RuntimeError("JAVA_HOME perlu menunjuk ke direktori instalasi JDK.")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName("Analisis Katalog Gempa Indonesia")
        .config("spark.sql.caseSensitive", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parquet_bytes(directory):
    return sum(path.stat().st_size for path in directory.rglob("*.parquet"))


def extract(spark, raw_path, staging_path, output_dir):
    schema = T.StructType([T.StructField(field, T.StringType()) for field in FIELDS])
    source = (
        spark.read.schema(schema).option("header", True).option("enforceSchema", False)
        .option("delimiter", "\t").option("mode", "FAILFAST").csv(raw_path.resolve().as_uri())
    )
    latitude = F.expr("try_cast(latitude as double)")
    longitude = F.expr("try_cast(longitude as double)")
    valid_coords = latitude.between(-90, 90) & longitude.between(-180, 180)
    inside = latitude.between(REGION["latitude_min"], REGION["latitude_max"]) & longitude.between(
        REGION["longitude_min"], REGION["longitude_max"]
    )
    outside = F.coalesce(valid_coords & ~inside, F.lit(False))
    totals = source.agg(F.count("*").alias("rows"), F.count_if(outside).alias("outside")).first()
    scoped = source.where(~outside)
    scoped.write.mode("overwrite").parquet(staging_path.resolve().as_uri())
    write_json(output_dir / "ekstraksi.json", {
        "rows_before": totals.rows, "rows_after": totals.rows - totals.outside,
        "outside_region": totals.outside, "region_inclusive": REGION, "raw_bytes": raw_path.stat().st_size,
        "parquet_bytes": parquet_bytes(staging_path), "columns": scoped.schema.jsonValue(),
        "path": "data/staging/events", "partition_by": [],
        "scope_rule": "Buang koordinat yang valid secara geografis namun di luar kotak studi; nilai tidak valid diperiksa pada tahap 5.",
    })
    return spark.read.parquet(staging_path.resolve().as_uri())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("hasil"))
    args = parser.parse_args()
    spark = spark_session()
    try:
        extract(spark, args.data_dir / "raw" / FILENAME, args.data_dir / "staging/events", args.output_dir)
    finally:
        spark.stop()
