"""Executable Spark SQL optimization evidence for FraudStream.

Demonstrates the techniques required by the IT4043E rubric on the FraudStream
transaction schema at realistic scale:
  - Custom business UDF (risk_band)
  - BroadcastHashJoin for small merchant lookup table
  - Forced SortMergeJoin for large customer dimension table
  - Multi-partition Parquet write + real FileScan PartitionFilters pruning
  - Cache/persist reuse timing comparison & captured physical execution plans
"""
from __future__ import annotations
import argparse, json, shutil, time
from pathlib import Path


def run(output: str, num_tx: int = 6000) -> dict:
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StringType

    spark = (SparkSession.builder
             .appName("fraudstream-spark-optimization")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    try:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

        @F.udf(StringType())
        def risk_band(score):
            return "BLOCK" if score >= 0.75 else "REVIEW" if score >= 0.45 else "APPROVE"

        dates = ["2026-10-04", "2026-10-05", "2026-10-06"]
        hours = ["08", "09", "10", "11"]
        rows = [
            (
                f"tx_{i:06d}",
                f"cus_{i % 500:04d}",
                f"m_{i % 25:03d}",
                round((i % 100) / 100.0, 2),
                dates[i % len(dates)],
                hours[(i // len(dates)) % len(hours)],
            )
            for i in range(num_tx)
        ]
        out_dir = Path(output)
        out_dir.mkdir(parents=True, exist_ok=True)
        parquet_dir = out_dir / "partitioned_tx_parquet"
        if parquet_dir.exists():
            shutil.rmtree(parquet_dir)

        raw_tx = spark.createDataFrame(
            rows,
            ["transaction_id", "customer_id", "merchant_id", "risk_score", "event_date", "event_hour"],
        )
        raw_tx.write.mode("overwrite").partitionBy("event_date", "event_hour").parquet(str(parquet_dir))

        # Read back from partitioned Parquet to prove real FileScan PartitionFilters
        parquet_df = spark.read.parquet(str(parquet_dir))
        t0 = time.perf_counter()
        full_scan_count = parquet_df.count()
        full_scan_ms = round((time.perf_counter() - t0) * 1000, 2)

        pruned_scan = parquet_df.filter(
            (F.col("event_date") == "2026-10-04") & (F.col("event_hour") == "09")
        )
        t1 = time.perf_counter()
        pruned_count = pruned_scan.count()
        pruned_scan_ms = round((time.perf_counter() - t1) * 1000, 2)
        pruned_scan_plan = pruned_scan._jdf.queryExecution().executedPlan().toString()

        # BroadcastHashJoin (small merchant dim) + UDF + SortMergeJoin (customer dim)
        merchant = spark.createDataFrame(
            [(f"m_{i:03d}", "high" if i % 5 == 0 else "standard") for i in range(25)],
            ["merchant_id", "merchant_tier"],
        )
        customer = spark.createDataFrame(
            [(f"cus_{i:04d}", "vn" if i % 4 else "sg") for i in range(500)],
            ["customer_id", "customer_segment"],
        )

        tx_cached = parquet_df.repartition("event_date", "event_hour").cache()
        t_cold = time.perf_counter()
        tx_cached.count()
        cold_cache_ms = round((time.perf_counter() - t_cold) * 1000, 2)

        t_warm = time.perf_counter()
        tx_cached.count()
        warm_cache_ms = round((time.perf_counter() - t_warm) * 1000, 2)

        t_bj = time.perf_counter()
        broadcast_join = tx_cached.join(F.broadcast(merchant), "merchant_id").withColumn("decision", risk_band("risk_score"))
        bj_count = broadcast_join.count()
        broadcast_join_ms = round((time.perf_counter() - t_bj) * 1000, 2)

        t_smj = time.perf_counter()
        enriched = broadcast_join.join(customer, "customer_id")
        pruned_enriched = enriched.filter(
            (F.col("event_date") == "2026-10-04") & (F.col("event_hour") == "09")
        ).persist()
        enriched_rows = pruned_enriched.select("transaction_id", "decision", "merchant_tier", "customer_segment").count()
        sort_merge_ms = round((time.perf_counter() - t_smj) * 1000, 2)

        plans = {
            "parquet_partition_pruning": pruned_scan_plan,
            "broadcast_join": broadcast_join._jdf.queryExecution().executedPlan().toString(),
            "sort_merge_and_pruning": pruned_enriched._jdf.queryExecution().executedPlan().toString(),
        }
        (out_dir / "execution_plans.json").write_text(json.dumps(plans, indent=2), encoding="utf-8")

        summary = {
            "total_parquet_rows": full_scan_count,
            "total_partitions": len(dates) * len(hours),
            "rows_after_partition_pruning": pruned_count,
            "enriched_pruned_rows": enriched_rows,
            "partition_filters_present": "PartitionFilters:" in pruned_scan_plan,
            "broadcast_join_present": "BroadcastHashJoin" in plans["broadcast_join"],
            "sort_merge_join_present": "SortMergeJoin" in plans["sort_merge_and_pruning"],
            "cache_persisted": True,
            "udf_applied": True,
            "timings_ms": {
                "full_parquet_scan_ms": full_scan_ms,
                "pruned_parquet_scan_ms": pruned_scan_ms,
                "cold_cache_materialize_ms": cold_cache_ms,
                "warm_cache_reuse_ms": warm_cache_ms,
                "broadcast_join_with_udf_ms": broadcast_join_ms,
                "sort_merge_join_pruned_ms": sort_merge_ms,
            },
            "broadcast_join_rows": bj_count,
        }
        (out_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        return summary
    finally:
        spark.stop()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="out/spark-optimization")
    p.add_argument("--num-tx", type=int, default=6000)
    a = p.parse_args()
    print(json.dumps(run(a.output, a.num_tx), indent=2))
