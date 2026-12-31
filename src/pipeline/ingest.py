"""Kafka to bronze: keep every message as received. Restarting continues from the checkpoint."""

import argparse
import os

from pipeline.spark import LAKE, session


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-per-batch", type=int, default=20_000)
    args = parser.parse_args()
    spark = session("ingest")
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", os.environ["KAFKA"])
              .option("subscribe", "payments")
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", args.max_per_batch)
              .load()
              .selectExpr("CAST(value AS STRING) AS value", "partition", "offset",
                          "timestamp AS received_at"))
    (stream.writeStream.format("parquet")
     .option("path", f"{LAKE}/bronze")
     .option("checkpointLocation", f"{LAKE}/checkpoints/bronze")
     .trigger(availableNow=True)  # read what is there, then stop: a scheduler decides how often
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
