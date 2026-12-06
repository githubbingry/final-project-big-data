"""Bangun tabel kejadian analitik dengan dimensi kalender UTC."""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from gempa.source import write_json
from gempa.storage import parquet_bytes, spark_session


EVENT_FIELDS = (
    "event_id", "event_time", "event_date", "year", "month", "latitude", "longitude",
    "depth_km", "magnitude", "magnitude_type", "depth_class", "magnitude_class",
    "grid_lat", "grid_lon", "is_m5", "place",
)


def represent(spark, clean_events, analytics_path, output_dir):
    dated = clean_events.withColumn("event_date", F.to_date("event_time"))
    calendar = (
        dated.agg(F.min("event_date").alias("start"), F.max("event_date").alias("end"))
        .select(F.explode(F.sequence("start", "end")).alias("event_date"))
        .select("event_date", F.year("event_date").alias("year"), F.month("event_date").alias("month"))
    )
    analytics = (
        dated.join(F.broadcast(calendar), "event_date", "inner")
        .withColumn("depth_class", F.when(F.col("depth_km") < 70, "dangkal")
                    .when(F.col("depth_km") < 300, "menengah").otherwise("dalam"))
        .withColumn("magnitude_class", F.when(F.col("magnitude") < 4, "<4")
                    .when(F.col("magnitude") < 5, "4–<5")
                    .when(F.col("magnitude") < 6, "5–<6").otherwise("≥6"))
        .withColumn("grid_lat", F.floor("latitude").cast("int"))
        .withColumn("grid_lon", F.floor("longitude").cast("int"))
        .withColumn("is_m5", F.col("magnitude") >= 5)
        .select(*EVENT_FIELDS)
    )
    analytics.repartition("year").write.mode("overwrite").partitionBy("year").parquet(analytics_path.resolve().as_uri())
    result = spark.read.parquet(analytics_path.resolve().as_uri()).select(*EVENT_FIELDS)
    years = result.groupBy("year").count().orderBy("year").collect()
    write_json(output_dir / "representasi.json", {
        "path": "data/analytics/events", "partition_by": ["year"],
        "granularity": "Satu baris per event_id", "calendar_days": calendar.count(),
        "rows": sum(row["count"] for row in years), "column_count": len(result.columns),
        "rows_by_year": {str(row.year): row["count"] for row in years},
        "bytes": parquet_bytes(analytics_path), "columns": result.schema.jsonValue(),
    })
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("hasil"))
    args = parser.parse_args()
    spark = spark_session()
    try:
        cleaned = spark.read.parquet((args.data_dir / "clean/events").resolve().as_uri())
        represent(spark, cleaned, args.data_dir / "analytics/events", args.output_dir)
    finally:
        spark.stop()
