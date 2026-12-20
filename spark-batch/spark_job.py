"""Executable PySpark batch job for FraudStream's raw-to-cleaned layer.

This job intentionally keeps the project contract in the existing validator,
while Spark owns the actual read/write and Parquet materialisation. It supports
local paths for tests and ``hdfs://`` paths when submitted to the cluster.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "data-generator"))
sys.path.insert(0, str(ROOT / "spark-batch"))
from batch_job import process_batch  # noqa: E402


FX_TO_VND = [
    ("VND", 1.0),
    ("USD", 25000.0),
    ("SGD", 18500.0),
    ("EUR", 27000.0),
    ("GBP", 31500.0),
    ("JPY", 165.0),
]


def write_curated_features(spark, cleaned_rows: list[dict], base: str, batch_id: str) -> dict:
    """Materialise multi-stage curated features & pivot/unpivot analytics in Parquet.

    Stages:
      1. Broadcast FX join -> canonical ``amount_vnd`` & ``log_amount_vnd``.
      2. Channel-level statistical profiling (mean, stddev, p01/p99) ->
         ``amount_zscore_channel``, ``is_amount_outlier``, ``amount_winsorized``.
      3. Strict anti-leakage event-time windows ``rangeBetween(-W, -1)`` ->
         velocity, failure ratio, device sharing, 7d ratio, novelty flags.
      4. Pivot (channel x status) and Unpivot (``stack``) reconciliation summary.
    """
    if not cleaned_rows:
        return {"curated_records": 0, "outlier_records": 0, "channel_status_pivot": [], "unpivot_total": 0}
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    df = (spark.createDataFrame(cleaned_rows)
          .withColumn("event_ts", F.to_timestamp("event_time"))
          .withColumn("event_epoch", F.col("event_ts").cast("long"))
          .withColumn("event_hour", F.date_format("event_ts", "HH")))

    # Stage 1: Broadcast FX currency normalization
    fx_df = spark.createDataFrame(FX_TO_VND, ["currency", "fx_rate_vnd"])
    df = (df.join(F.broadcast(fx_df), on="currency", how="left")
            .withColumn("amount_vnd", F.col("amount") * F.coalesce(F.col("fx_rate_vnd"), F.lit(1.0)))
            .withColumn("log_amount_vnd", F.log1p(F.col("amount_vnd")))
            .drop("fx_rate_vnd"))

    # Stage 2: Channel-level statistical outlier detection & winsorization
    channel_stats = (df.groupBy("channel").agg(
        F.avg("amount_vnd").alias("ch_mean"),
        F.stddev_pop("amount_vnd").alias("ch_std"),
        F.expr("percentile_approx(amount_vnd, 0.01)").alias("ch_p01"),
        F.expr("percentile_approx(amount_vnd, 0.99)").alias("ch_p99"),
    ))
    df = (df.join(F.broadcast(channel_stats), on="channel", how="left")
            .withColumn(
                "amount_zscore_channel",
                F.when(F.col("ch_std") > 0, (F.col("amount_vnd") - F.col("ch_mean")) / F.col("ch_std")).otherwise(F.lit(0.0)),
            )
            .withColumn("is_amount_outlier", F.abs(F.col("amount_zscore_channel")) >= F.lit(3.0))
            .withColumn(
                "amount_winsorized",
                F.least(F.greatest(F.col("amount_vnd"), F.col("ch_p01")), F.col("ch_p99")),
            )
            .drop("ch_mean", "ch_std", "ch_p01", "ch_p99"))

    # Stage 3: Anti-leakage event-time behavioral windows (excluding current row)
    card_5m = Window.partitionBy("card_id_hash").orderBy("event_epoch").rangeBetween(-300, -1)
    card_10m = Window.partitionBy("card_id_hash").orderBy("event_epoch").rangeBetween(-600, -1)
    card_1h = Window.partitionBy("card_id_hash").orderBy("event_epoch").rangeBetween(-3600, -1)
    card_7d = Window.partitionBy("card_id_hash").orderBy("event_epoch").rangeBetween(-604800, -1)
    device_1h = Window.partitionBy("device_id_hash").orderBy("event_epoch").rangeBetween(-3600, -1)
    merchant_history = Window.partitionBy("customer_id", "merchant_id").orderBy("event_epoch").rangeBetween(Window.unboundedPreceding, -1)
    country_history = Window.partitionBy("customer_id", "country").orderBy("event_epoch").rangeBetween(Window.unboundedPreceding, -1)

    curated = (df
        .withColumn("tx_count_5m", F.coalesce(F.count("transaction_id").over(card_5m), F.lit(0)))
        .withColumn("tx_velocity_per_min_5m", F.col("tx_count_5m") / F.lit(5.0))
        .withColumn("tx_count_1h", F.coalesce(F.count("transaction_id").over(card_1h), F.lit(0)))
        .withColumn("amount_sum_1h", F.coalesce(F.sum("amount_vnd").over(card_1h), F.lit(0.0)))
        .withColumn("failed_tx_count_10m", F.coalesce(F.sum(F.when(F.col("transaction_status") == "failed", 1).otherwise(0)).over(card_10m), F.lit(0)))
        .withColumn("failed_tx_count_1h", F.coalesce(F.sum(F.when(F.col("transaction_status") == "failed", 1).otherwise(0)).over(card_1h), F.lit(0)))
        .withColumn("fail_ratio_1h", F.when(F.col("tx_count_1h") > 0, F.col("failed_tx_count_1h") / F.col("tx_count_1h")).otherwise(F.lit(0.0)))
        .withColumn("unique_cards_per_device_1h", F.coalesce(F.size(F.collect_set("card_id_hash").over(device_1h)), F.lit(0)))
        .withColumn("amount_avg_7d", F.avg("amount_vnd").over(card_7d))
        .withColumn("amount_vs_avg_7d", F.when(F.col("amount_avg_7d") > 0, F.col("amount_vnd") / F.col("amount_avg_7d")))
        .withColumn("is_new_merchant", F.when(F.coalesce(F.count("merchant_id").over(merchant_history), F.lit(0)) == 0, F.lit(True)).otherwise(F.lit(False)))
        .withColumn("is_new_country", F.when(F.coalesce(F.count("country").over(country_history), F.lit(0)) == 0, F.lit(True)).otherwise(F.lit(False)))
        .drop("event_ts", "event_epoch", "amount_avg_7d", "tx_count_1h", "failed_tx_count_1h")
        .cache())

    curated_count = curated.count()
    outlier_count = curated.filter(F.col("is_amount_outlier")).count()
    curated.write.mode("errorifexists").partitionBy("event_date", "event_hour").parquet(f"{base}/curated/batch_id={batch_id}")

    # Stage 4: Pivot & Unpivot summary (channel x transaction_status)
    pivoted = (curated.groupBy("channel")
               .pivot("transaction_status", ["success", "failed"])
               .agg(F.count("transaction_id"))
               .fillna(0)
               .orderBy("channel"))
    pivot_rows = [row.asDict() for row in pivoted.collect()]
    unpivoted = pivoted.select(
        "channel",
        F.expr("stack(2, 'success', success, 'failed', failed) as (transaction_status, tx_count)"),
    )
    unpivot_total = int(unpivoted.agg(F.sum("tx_count")).collect()[0][0] or 0)
    curated.unpersist()

    return {
        "curated_records": curated_count,
        "outlier_records": outlier_count,
        "channel_status_pivot": pivot_rows,
        "unpivot_total": unpivot_total,
    }


def run_spark_batch(input_path: str, output_root: str, batch_id: str, reference_time: str) -> dict:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("fraudstream-batch").getOrCreate()
    try:
        # wholetext preserves source order, which is required for late-event semantics.
        content = spark.read.text(input_path).collect()
        lines = [row["value"] for row in content]
        raw = ("\n".join(lines) + "\n").encode("utf-8")
        result = process_batch(
            lines, raw, batch_id, run_id=f"spark-{batch_id}",
            reference_time=datetime.fromisoformat(reference_time.replace("Z", "+00:00")).astimezone(timezone.utc),
        )
        base = output_root.rstrip("/")
        # Spark's text writer creates a directory containing part files.  The
        # directory itself is the immutable commit marker, not a made-up JSON
        # filename inside it.
        marker = f"{base}/manifests/batch_id={batch_id}"
        hadoop = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
        if hadoop.exists(spark._jvm.org.apache.hadoop.fs.Path(marker)):
            raise RuntimeError(f"batch_id {batch_id} already exists; use a new immutable batch_id")
        if result["cleaned_rows"]:
            spark.createDataFrame(result["cleaned_rows"]).write.mode("errorifexists").partitionBy("event_date").parquet(f"{base}/cleaned/batch_id={batch_id}")
        curated_summary = write_curated_features(
            spark, result["cleaned_rows"], base, batch_id
        )
        result["manifest"]["metrics"]["curated_records"] = curated_summary["curated_records"]
        result["manifest"]["metrics"]["outlier_records"] = curated_summary["outlier_records"]
        result["manifest"]["metrics"]["channel_status_pivot"] = curated_summary["channel_status_pivot"]
        result["manifest"]["metrics"]["unpivot_reconciled"] = (
            curated_summary["unpivot_total"] == curated_summary["curated_records"]
        )
        result["manifest"]["feature_contract_version"] = "feature_v2"
        for route, rows in (("raw/invalid", result["invalid_rows"]), ("late_events", result["late_rows"]), ("raw/duplicate", result["duplicate_rows"])):
            if rows:
                spark.createDataFrame([(json.dumps(row, ensure_ascii=False),) for row in rows], ["value"]).write.mode("errorifexists").text(f"{base}/{route}/batch_id={batch_id}")
        spark.createDataFrame([(json.dumps(result["manifest"], ensure_ascii=False),)], ["value"]).write.mode("errorifexists").text(f"{base}/manifests/batch_id={batch_id}")
        return result["manifest"]
    finally:
        spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--input-path", required=True); p.add_argument("--output-root", required=True)
    p.add_argument("--batch-id", required=True); p.add_argument("--reference-time", required=True)
    a = p.parse_args()
    print(json.dumps(run_spark_batch(a.input_path, a.output_root, a.batch_id, a.reference_time), ensure_ascii=False))
