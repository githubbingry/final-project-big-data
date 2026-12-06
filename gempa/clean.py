"""Validasi tipe, kelengkapan, rentang, dan keunikan kejadian."""

import argparse
from pathlib import Path
from time import perf_counter

from pyspark.sql import Window, functions as F

from gempa.source import write_json
from gempa.storage import parquet_bytes, spark_session


# AzGapFM and azgapFM are distinct source fields with intentionally unambiguous names here.
SCHEMA = {
    "eventID": ("event_id", "string"), "datetime": ("event_time", "timestamp"),
    "latitude": ("latitude", "double"), "longitude": ("longitude", "double"),
    "magnitude": ("magnitude", "double"), "mag_type": ("magnitude_type", "string"),
    "depth": ("depth_km", "double"), "phasecount": ("phase_count", "int"),
    "azimuth_gap": ("azimuth_gap", "double"), "location": ("place", "string"),
    "agency": ("agency", "string"), "datetimeFM": ("focal_time", "timestamp"),
    "latFM": ("focal_latitude", "double"), "lonFM": ("focal_longitude", "double"),
    "magFM": ("focal_magnitude", "double"), "magTypeFM": ("focal_magnitude_type", "string"),
    "depthFM": ("focal_depth_km", "double"), "phasecountFM": ("focal_phase_count", "int"),
    "AzGapFM": ("focal_catalog_az_gap", "double"), "scalarMoment": ("scalar_moment", "double"),
    "Mrr": ("m_rr", "double"), "Mtt": ("m_tt", "double"), "Mpp": ("m_pp", "double"),
    "Mrt": ("m_rt", "double"), "Mrp": ("m_rp", "double"), "Mtp": ("m_tp", "double"),
    "varianceReduction": ("variance_reduction", "double"), "doubleCouple": ("double_couple", "double"),
    "clvd": ("clvd", "double"), "strikeNP1": ("strike_np1", "double"),
    "dipNP1": ("dip_np1", "double"), "rakeNP1": ("rake_np1", "double"),
    "strikeNP2": ("strike_np2", "double"), "dipNP2": ("dip_np2", "double"),
    "rakeNP2": ("rake_np2", "double"), "azgapFM": ("focal_solution_az_gap", "double"),
    "misfit": ("misfit", "double"),
}
CORE = ("event_id", "event_time", "latitude", "longitude", "depth_km", "magnitude")


def blank(column):
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def profile(frame, nulls):
    row = frame.agg(
        F.count("*").alias("rows"),
        *[F.count_if(is_blank).alias(column) for column, is_blank in nulls.items()],
    ).first().asDict()
    rows = row.pop("rows")
    return {"rows": rows, "blank_by_column": row, "blank_cells_pct": (
        100 * sum(row.values()) / (rows * len(nulls)) if rows else 0
    )}


def clean(spark, staged, staging_path, clean_path, output_dir):
    started = perf_counter()
    before = profile(staged, {column: blank(column) for column in SCHEMA})
    typed = staged.select(*[
        F.expr(f"try_cast(nullif(trim(`{raw}`), '') as {kind})").alias(name)
        for raw, (name, kind) in SCHEMA.items()
    ])
    for column in ("magnitude_type", "place"):
        typed = typed.withColumn(column, F.coalesce(F.col(column), F.lit("Tidak diketahui")))
    rules = {
        "missing_core": F.greatest(*[F.col(column).isNull().cast("int") for column in CORE]) == 1,
        "invalid_coordinates": ~F.col("latitude").between(-90, 90) | ~F.col("longitude").between(-180, 180),
        "invalid_depth": ~F.col("depth_km").between(0, 700),
        "invalid_magnitude": ~F.col("magnitude").between(-2, 10),
    }
    reason = F.when(rules["missing_core"], F.lit("missing_core"))
    for name, predicate in list(rules.items())[1:]:
        reason = reason.when(predicate, F.lit(name))
    flagged = typed.withColumn("rejection_reason", reason).persist()
    try:
        violations = flagged.agg(*[F.count_if(predicate).alias(name) for name, predicate in rules.items()]).first().asDict()
        removed = {
            row.rejection_reason: row["count"]
            for row in flagged.groupBy("rejection_reason").count().collect() if row.rejection_reason
        }
        valid = flagged.where(F.col("rejection_reason").isNull()).drop("rejection_reason")
        ordering = Window.partitionBy("event_id").orderBy("event_time", F.to_json(F.struct(*valid.columns)))
        canonical = valid.withColumn("rank", F.row_number().over(ordering)).where(F.col("rank") == 1).drop("rank")
        canonical.write.mode("overwrite").parquet(clean_path.resolve().as_uri())
        result = spark.read.parquet(clean_path.resolve().as_uri())
    finally:
        flagged.unpersist()
    after = profile(result, {column: F.col(column).isNull() for column in result.columns})
    bounds = result.agg(
        F.min("event_time").cast("string").alias("from_utc"), F.max("event_time").cast("string").alias("to_utc"),
        *[operation(column).alias(f"{name}_{column}")
          for column in ("latitude", "longitude", "depth_km", "magnitude")
          for name, operation in (("min", F.min), ("max", F.max), ("mean", F.avg))],
    ).first().asDict()
    duplicates = before["rows"] - sum(removed.values()) - after["rows"]
    write_json(output_dir / "kualitas.json", {
        "before": dict(before, bytes=parquet_bytes(staging_path)),
        "after": dict(after, bytes=parquet_bytes(clean_path)),
        "violations_by_rule": violations, "removed_by_reason": removed, "removed_duplicate_ids": duplicates,
        "duplicate_ids_after": 0, "invalid_required_after": 0, "summary": bounds,
        "recode_text": {name: before["blank_by_column"][raw] for raw, name in
                        (("mag_type", "magnitude_type"), ("location", "place"))},
        "elapsed_seconds": round(perf_counter() - started, 3),
        "spark_master": spark.sparkContext.master, "input_partitions": staged.rdd.getNumPartitions(),
        "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
        "path": "data/clean/events", "columns": result.schema.jsonValue(), "partition_by": [],
    })
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("hasil"))
    args = parser.parse_args()
    spark = spark_session()
    staging = args.data_dir / "staging/events"
    try:
        clean(spark, spark.read.parquet(staging.resolve().as_uri()), staging, args.data_dir / "clean/events", args.output_dir)
    finally:
        spark.stop()
