"""Spark SQL results and a partition-pruning comparison for the report."""

import csv
import json
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession


ANALYSIS_SQL = {
    "a01": """
        SELECT year,
               MIN(event_date) AS first_event_date,
               MAX(event_date) AS last_event_date,
               MONTH(MAX(event_date)) - MONTH(MIN(event_date)) + 1 AS months_in_span,
               COUNT(DISTINCT month) AS months_observed,
               COUNT(*) AS events,
               ROUND(COUNT(*) / COUNT(DISTINCT month), 2) AS events_per_observed_month,
               COUNT_IF(is_m5) AS strong_events,
               MAX(magnitude) AS max_magnitude
        FROM events
        GROUP BY year
        ORDER BY year
    """,
    "a02": """
        SELECT magnitude_class, magnitude_type, COUNT(*) AS events,
               MIN(magnitude) AS min_magnitude, MAX(magnitude) AS max_magnitude
        FROM events
        GROUP BY magnitude_class, magnitude_type
        ORDER BY min_magnitude, magnitude_class, magnitude_type
    """,
    "a03": """
        SELECT depth_class, COUNT(*) AS events,
               ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS share_pct
        FROM events
        GROUP BY depth_class
        ORDER BY CASE depth_class WHEN 'dangkal' THEN 0 WHEN 'menengah' THEN 1 ELSE 2 END
    """,
    "a04": """
        SELECT grid_lat, grid_lon, COUNT(*) AS events
        FROM events
        GROUP BY grid_lat, grid_lon
        ORDER BY events DESC, grid_lat, grid_lon
    """,
    "a05": """
        SELECT depth_class, COUNT(*) AS events, COUNT_IF(is_m5) AS strong_events,
               ROUND(100.0 * COUNT_IF(is_m5) / COUNT(*), 2) AS strong_share_pct
        FROM events
        GROUP BY depth_class
        ORDER BY CASE depth_class WHEN 'dangkal' THEN 0 WHEN 'menengah' THEN 1 ELSE 2 END
    """,
    "a06": """
        SELECT grid_lat, grid_lon, COUNT(*) AS events,
               COUNT_IF(is_m5) AS strong_events,
               ROUND(100.0 * COUNT_IF(is_m5) / COUNT(*), 2) AS strong_share_pct
        FROM events
        GROUP BY grid_lat, grid_lon
        HAVING COUNT(*) >= 30
        ORDER BY strong_share_pct DESC, events DESC, grid_lat, grid_lon
    """,
    "a07": """
        SELECT magnitude_type, COUNT(*) AS events,
               ROUND(AVG(depth_km), 2) AS avg_depth_km,
               ROUND(AVG(magnitude), 2) AS avg_magnitude,
               ROUND(CORR(depth_km, magnitude), 4) AS pearson_r
        FROM events
        GROUP BY magnitude_type
        HAVING COUNT(*) >= 30
        ORDER BY events DESC, magnitude_type
    """,
    "top_events": """
        SELECT event_id,
               DATE_FORMAT(event_time, "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX") AS event_time,
               magnitude, magnitude_type, depth_km, latitude, longitude, place
        FROM events
        ORDER BY magnitude DESC, event_time, event_id
        LIMIT 10
    """,
}


def _write_csv(query: DataFrame, destination: Path) -> None:
    with destination.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream)
        writer.writerow(query.columns)
        writer.writerows(query.toLocalIterator())


def _benchmark_partition_pruning(
    spark: SparkSession, analytics_path: Path, year: int
) -> dict:
    analytics_path = analytics_path.resolve()
    files = sorted(analytics_path.rglob("*.parquet"))
    year_files = [
        path for path in files if f"year={year}" in path.relative_to(analytics_path).parts
    ]
    if not year_files:
        raise ValueError(f"Partisi year={year} tidak ditemukan di {analytics_path}.")

    # Resolve files in Python so local Hadoop can read partitions on Windows.
    parquet = spark.read.option("basePath", analytics_path.as_posix()).parquet(
        *(path.as_posix() for path in files)
    )
    parquet.createOrReplaceTempView("partition_benchmark_events")
    baseline = f"""
        SELECT COUNT(*) AS events, ROUND(AVG(magnitude), 6) AS avg_magnitude
        FROM partition_benchmark_events
        WHERE YEAR(event_date) = {year}
    """
    statements = {
        "baseline": baseline,
        "optimized": f"{baseline.rstrip()} AND year = {year}",
    }
    results = {}
    try:
        queries = {name: spark.sql(sql) for name, sql in statements.items()}
        for query in queries.values():
            query.collect()

        times = {name: [] for name in queries}
        for repetition in range(3):
            order = ("baseline", "optimized")
            if repetition % 2 == 1:
                order = order[::-1]
            for name in order:
                start = perf_counter()
                results[name] = queries[name].collect()[0].asDict()
                times[name].append(perf_counter() - start)

        if results["baseline"] != results["optimized"]:
            raise ValueError("Kueri pembanding dan kueri optimasi menghasilkan nilai berbeda.")

        return {
            "year": year,
            "result": results["baseline"],
            "method": (
                "Satu pemanasan per kueri dan median tiga aksi Spark collect. "
                "Urutan pengukuran diselang-seling. Ukuran kandidat merupakan total "
                "ukuran file Parquet pada cakupan pemindaian sebelum proyeksi kolom. "
                "Waktu mencakup penjadwalan Spark dan cache sistem operasi lokal."
            ),
            "billing": "Pemrosesan lokal tanpa tagihan kueri.",
            "variants": {
                name: {
                    "sql": statements[name].strip(),
                    "candidate_files": len(candidate_files),
                    "candidate_parquet_bytes": sum(
                        path.stat().st_size for path in candidate_files
                    ),
                    "seconds": [round(seconds, 6) for seconds in times[name]],
                    "median_seconds": round(median(times[name]), 6),
                    "physical_plan": spark.sql(
                        f"EXPLAIN FORMATTED {statements[name]}"
                    ).first()[0],
                }
                for name, candidate_files in (
                    ("baseline", files), ("optimized", year_files)
                )
            },
        }
    finally:
        spark.catalog.dropTempView("partition_benchmark_events")


def run_analyses(
    spark: SparkSession, analytics: DataFrame, analytics_path: Path, output_dir: Path
) -> None:
    """Export A1–A7, the strongest catalog events, and a local Spark benchmark."""
    output_dir.mkdir(parents=True, exist_ok=True)
    analytics.createOrReplaceTempView("events")
    try:
        for name, sql in ANALYSIS_SQL.items():
            _write_csv(spark.sql(sql), output_dir / f"{name}.csv")
    finally:
        spark.catalog.dropTempView("events")

    # Use the second most recent catalog year to avoid the partial final year.
    years = analytics.select("year").distinct().orderBy("year", ascending=False).take(2)
    if not years:
        raise ValueError("Tabel analitik kosong. Tidak ada partisi untuk diuji.")
    benchmark_year = years[-1]["year"]
    benchmark = _benchmark_partition_pruning(spark, analytics_path, benchmark_year)
    with (output_dir / "benchmark.json").open("w", encoding="utf-8") as stream:
        json.dump(benchmark, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
