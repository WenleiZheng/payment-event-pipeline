"""Bronze to silver (one row per event), quarantine (with a reason) and gold (daily totals)."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.spark import LAKE, session

SCHEMA = ("event_id STRING, account_id STRING, merchant_id STRING, amount_cents LONG, "
          "currency STRING, occurred_at STRING")


def classify(bronze: DataFrame) -> DataFrame:
    """Parse each message and give rejected ones the first rule they break."""
    parsed = bronze.withColumn("e", F.from_json("value", SCHEMA)).select("*", "e.*").drop("e")
    parsed = parsed.withColumn("occurred", F.to_timestamp("occurred_at", "yyyy-MM-dd'T'HH:mm:ssX"))
    reason = (F.when(F.col("event_id").isNull(), "unreadable")
              .when(F.col("amount_cents").isNull(), "missing_amount")
              .when(F.col("amount_cents") <= 0, "non_positive_amount")
              .when(F.col("occurred").isNull(), "bad_time")
              # isin() of NULL is NULL, not false, so a missing value needs its own rule.
              .when(F.col("currency").isNull(), "missing_currency")
              .when(~F.col("currency").isin("EUR", "GBP", "USD"), "unknown_currency")
              .when(F.col("merchant_id").isNull(), "missing_merchant"))
    return parsed.withColumn("reason", reason)


def deduplicate(valid: DataFrame) -> DataFrame:
    return valid.dropDuplicates(["event_id"])


def daily_totals(silver: DataFrame) -> DataFrame:
    return silver.groupBy("day", "merchant_id", "currency").agg(
        F.count("*").alias("payments"), F.sum("amount_cents").alias("amount_cents"))


def main() -> None:
    spark = session("transform")
    rows = classify(spark.read.parquet(f"{LAKE}/bronze"))
    rows.where("reason IS NOT NULL").select("value", "reason", "partition", "offset") \
        .write.mode("overwrite").parquet(f"{LAKE}/quarantine")
    silver = deduplicate(rows.where("reason IS NULL")).select(
        "event_id", "account_id", "merchant_id", "amount_cents", "currency", "occurred",
        F.to_date("occurred").alias("day"))
    silver.write.mode("overwrite").partitionBy("day").parquet(f"{LAKE}/silver")
    daily_totals(spark.read.parquet(f"{LAKE}/silver")).write.mode("overwrite").parquet(f"{LAKE}/gold")


if __name__ == "__main__":
    main()
