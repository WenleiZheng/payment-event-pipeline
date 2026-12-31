import glob
import os

from pyspark.sql import SparkSession

LAKE = os.environ.get("LAKE", "/opt/lake")


def session(name: str) -> SparkSession:
    return (SparkSession.builder.appName(name).master("local[4]")
            .config("spark.jars", ",".join(glob.glob("/opt/jars/*.jar")))
            .config("spark.driver.memory", "2g")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate())
