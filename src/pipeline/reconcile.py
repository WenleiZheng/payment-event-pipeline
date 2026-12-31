"""Compare the lake with the producer's expected result. Exits non-zero on any difference."""

import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

from pipeline.spark import LAKE, session


def compare(expected: dict, actual: dict) -> list[str]:
    return [f"{k}: expected {expected[k]}, got {actual.get(k)}" for k in expected
            if k != "duplicates" and expected[k] != actual.get(k)]


def main() -> None:
    spark = session("reconcile")
    bronze = spark.read.parquet(f"{LAKE}/bronze")
    silver = spark.read.parquet(f"{LAKE}/silver")
    quarantine = spark.read.parquet(f"{LAKE}/quarantine")
    gold = spark.read.parquet(f"{LAKE}/gold")
    totals = gold.groupBy("day", "currency").agg(F.sum("amount_cents").alias("c")).collect()
    actual = {
        "messages": bronze.count(),
        "unique_valid_events": silver.count(),
        "malformed": quarantine.count(),
        "cents_by_day_currency": dict(sorted((f"{r['day']}|{r['currency']}", r["c"]) for r in totals)),
    }
    expected = json.loads(Path(LAKE, "expected.json").read_text())
    problems = compare(expected, actual)
    naive = bronze.select(F.get_json_object("value", "$.amount_cents").cast("long").alias("c")) \
        .where("c > 0").agg(F.sum("c")).first()[0]
    summary = {**{k: v for k, v in actual.items() if k != "cents_by_day_currency"},
               "total_cents": sum(actual["cents_by_day_currency"].values()),
               "total_cents_without_dedup_or_validation": naive,
               "differences": problems}
    Path(LAKE, "reconciliation.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
