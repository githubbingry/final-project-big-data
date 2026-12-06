"""Jalankan akuisisi, transformasi Spark, analisis, dan ekspor artefak dashboard."""

import argparse
import csv
import gzip
import io
from pathlib import Path

from pyspark.sql import functions as F

from gempa.acquire import acquire
from gempa.analysis import run_analyses
from gempa.clean import clean
from gempa.features import EVENT_FIELDS, represent
from gempa.model import train_and_evaluate
from gempa.storage import extract, spark_session


def export_dashboard(analytics, destination):
    events = analytics.select(*EVENT_FIELDS).withColumn(
        "event_time", F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
    ).orderBy("event_time", "event_id")
    with destination.open("wb") as output:
        with gzip.GzipFile(filename="", fileobj=output, mode="wb", mtime=0) as compressed:
            with io.TextIOWrapper(compressed, encoding="utf-8", newline="") as target:
                writer = csv.writer(target)
                writer.writerow(EVENT_FIELDS)
                writer.writerows(events.toLocalIterator())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, default=Path("hasil"))
    args = parser.parse_args()

    raw = acquire(args.source, args.data_dir / "raw", args.output_dir)
    staging_path = args.data_dir / "staging/events"
    clean_path = args.data_dir / "clean/events"
    analytics_path = args.data_dir / "analytics/events"
    spark = spark_session()
    try:
        print("Tahap 4: ekstraksi dan penyimpanan", flush=True)
        stage = extract(spark, raw, staging_path, args.output_dir)
        print("Tahap 5: validasi dan pembersihan", flush=True)
        cleaned = clean(spark, stage, staging_path, clean_path, args.output_dir)
        print("Tahap 6: representasi analitik", flush=True)
        analytics = represent(spark, cleaned, analytics_path, args.output_dir)
        print("Tahap 7: A1–A8, benchmark, dan ekspor", flush=True)
        run_analyses(spark, analytics, analytics_path, args.output_dir)
        train_and_evaluate(analytics, args.output_dir)
        export_dashboard(analytics, args.output_dir / "dashboard_events.csv.gz")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
