"""Bandingkan klasifikasi mayoritas dan regresi logistik dengan pemisahan temporal."""

import csv

from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from gempa.source import write_json


FEATURES = ["latitude", "longitude", "depth_km"]
CANDIDATE_THRESHOLDS = (0.01, 0.015, 0.02, 0.025, 0.03, 0.04, 0.05, 0.075, 0.1, 0.2, 0.5)


def classification_metrics(scored, threshold):
    predicted = F.col("score") >= threshold
    positive = F.col("label") == 1.0
    tp, fp, tn, fn = scored.agg(
        F.count_if(predicted & positive), F.count_if(predicted & ~positive),
        F.count_if(~predicted & ~positive), F.count_if(~predicted & positive),
    ).first()
    n = tp + tn + fp + fn
    return {
        "n": n, "positives": tp + fn, "threshold": threshold,
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn) if tp + fn else 0.0,
        "f1": 2 * tp / (2 * tp + fp + fn) if tp + fp + fn else 0.0,
        "accuracy": (tp + tn) / n, "tp": tp, "fp": fp, "tn": tn, "fn": fn,
    }


def evaluate(scored, threshold, model, split):
    return {
        "model": model, "split": split,
        **classification_metrics(scored, threshold),
        **{key: BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="score", metricName=metric, numBins=0,
        ).evaluate(scored) for key, metric in (("pr_auc", "areaUnderPR"), ("roc_auc", "areaUnderROC"))},
    }


def train_and_evaluate(analytics, output_dir):
    labeled = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(
        analytics.withColumn("label", F.col("is_m5").cast("double"))
    ).select("year", "event_date", "features", "label").cache()
    try:
        train = labeled.where(F.col("year") <= 2021)
        validation = labeled.where(F.col("year").between(2022, 2023))
        test = labeled.where(F.col("year") >= 2024)
        ranges = {}
        for name, frame in (("latih", train), ("validasi", validation), ("uji", test)):
            row = frame.agg(
                F.count("*").alias("n"), F.sum("label").cast("long").alias("positives"),
                F.min("event_date").cast("string").alias("from"), F.max("event_date").cast("string").alias("to"),
            ).first().asDict()
            if not row["positives"] or row["n"] == row["positives"]:
                raise ValueError(f"Pembagian {name} perlu memuat kedua kelas magnitudo.")
            ranges[name] = row
        prior = ranges["latih"]["positives"] / ranges["latih"]["n"]
        estimator = LogisticRegression(maxIter=40, regParam=0.01, elasticNetParam=0.0)
        model = estimator.fit(train)
        validation_scores = logistic_scores(model, validation).cache()
        try:
            choices = [classification_metrics(validation_scores, value) for value in CANDIDATE_THRESHOLDS]
            best = max(choices, key=lambda choice: (choice["f1"], choice["precision"], choice["threshold"]))
            threshold = best["threshold"]
            rows = []
            for name, frame, scores in (
                ("validasi", validation, validation_scores), ("uji", test, logistic_scores(model, test)),
            ):
                rows.append(evaluate(frame.select("label", F.lit(prior).alias("score")), 0.5, "mayoritas", name))
                rows.append(evaluate(scores, threshold, "regresi_logistik", name))
        finally:
            validation_scores.unpersist()
    finally:
        labeled.unpersist()
    with (output_dir / "a08_metrics.csv").open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    write_json(output_dir / "a08_protocol.json", {
        "ranges": ranges, "features": FEATURES, "target": "Magnitudo katalog M >= 5",
        "selected_threshold": threshold, "selection": "F1 validasi maksimum; ikatan precision lalu ambang lebih besar",
        "validation_candidates": choices, "baseline_training_prevalence": prior,
        "logistic_regression": {"reg_param": 0.01, "max_iter": 40, "elastic_net_param": 0.0,
                                "coefficients": list(model.coefficients), "intercept": model.intercept},
    })


def logistic_scores(model, frame):
    return model.transform(frame).select("label", vector_to_array("probability")[1].alias("score"))
