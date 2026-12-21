import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


LANDING = "data/landing"
BRONZE = "data/lakehouse/bronze"

# table name -> (file format, file name)
SOURCES = {
    "suppliers": ("csv", "suppliers.csv"),
    "products": ("csv", "products.csv"),
    "purchase_orders": ("csv", "purchase_orders.csv"),
    "shipments": ("json", "shipments.jsonl"),
}


def read_raw(spark: SparkSession, fmt: str, path: str) -> DataFrame:
    """Read a source file with every column kept as a string."""
    if fmt == "csv":
        return spark.read.option("header", True).option("inferSchema", False).csv(path)
    return spark.read.option("primitivesAsString", True).json(path)


def add_metadata(df: DataFrame, batch_id: str) -> DataFrame:
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(batch_id))
    )


def write_bronze(df: DataFrame, table: str) -> None:
    df.write.format("delta").mode("append").save(f"{BRONZE}/{table}")


def main() -> None:
    from lakehouse.spark_session import get_spark
    spark = get_spark("bronze")
    spark.sparkContext.setLogLevel("WARN")
    batch_id = uuid.uuid4().hex[:8]

    for table, (fmt, filename) in SOURCES.items():
        raw = read_raw(spark, fmt, f"{LANDING}/{filename}")
        write_bronze(add_metadata(raw, batch_id), table)
        rows = spark.read.format("delta").load(f"{BRONZE}/{table}").count()
        print(f"bronze.{table}: {rows} rows (batch {batch_id})")

    spark.stop()


if __name__ == "__main__":
    main()
