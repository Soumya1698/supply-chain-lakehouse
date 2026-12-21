from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F


BRONZE = "data/lakehouse/bronze"
SILVER = "data/lakehouse/silver"
QUARANTINE = "data/lakehouse/quarantine"


def blank_to_null(name: str) -> Column:
    """Trim a string column and turn empty strings into NULL."""
    trimmed = F.trim(F.col(name))
    return F.when(trimmed == "", F.lit(None)).otherwise(trimmed)


def dedupe(df: DataFrame, key: str) -> DataFrame:
    """Keep one row per key: the most recently ingested."""
    w = Window.partitionBy(key).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def clean_suppliers(df: DataFrame) -> DataFrame:
    typed = df.select(
        F.trim("supplier_id").alias("supplier_id"),
        F.trim("supplier_name").alias("supplier_name"),
        F.trim("country").alias("country"),
        F.col("lead_time_days").try_cast("int").alias("lead_time_days"),
        F.col("rating").try_cast("double").alias("rating"),
        "_ingested_at",
    )
    return dedupe(typed, "supplier_id")


def clean_products(df: DataFrame) -> DataFrame:
    typed = df.select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.col("unit_cost").try_cast("double").alias("unit_cost"),
        "_ingested_at",
    )
    return dedupe(typed, "product_id")


def clean_purchase_orders(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid_rows, rejected_rows)."""
    typed = df.select(
        F.trim("po_id").alias("po_id"),
        F.trim("supplier_id").alias("supplier_id"),
        F.trim("product_id").alias("product_id"),
        blank_to_null("order_date").try_cast("date").alias("order_date"),
        F.col("quantity").try_cast("int").alias("quantity"),
        F.col("unit_price").try_cast("double").alias("unit_price"),
        F.upper(F.trim("status")).alias("status"),
        "_ingested_at",
    )
    deduped = dedupe(typed, "po_id")
    reason = (
        F.when(F.col("order_date").isNull(), "missing_order_date")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity")
    )
    flagged = deduped.withColumn("reject_reason", reason)
    valid = flagged.filter("reject_reason IS NULL").drop("reject_reason")
    rejected = flagged.filter("reject_reason IS NOT NULL")
    return valid, rejected


def clean_shipments(df: DataFrame) -> DataFrame:
    typed = df.select(
        F.trim("shipment_id").alias("shipment_id"),
        F.trim("po_id").alias("po_id"),
        F.trim("carrier").alias("carrier"),
        F.col("ship_date").try_cast("date").alias("ship_date"),
        F.col("delivery_date").try_cast("date").alias("delivery_date"),
        F.col("delivered_qty").try_cast("int").alias("delivered_qty"),
        "_ingested_at",
    )
    return dedupe(typed, "shipment_id")


def read_bronze(spark: SparkSession, table: str) -> DataFrame:
    return spark.read.format("delta").load(f"{BRONZE}/{table}")


def write_delta(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def main() -> None:
    from lakehouse.spark_session import get_spark
    spark = get_spark("silver")
    spark.sparkContext.setLogLevel("WARN")

    suppliers = clean_suppliers(read_bronze(spark, "suppliers"))
    products = clean_products(read_bronze(spark, "products"))
    orders, rejected = clean_purchase_orders(read_bronze(spark, "purchase_orders"))
    shipments = clean_shipments(read_bronze(spark, "shipments"))

    write_delta(suppliers, f"{SILVER}/suppliers")
    write_delta(products, f"{SILVER}/products")
    write_delta(orders, f"{SILVER}/purchase_orders")
    write_delta(shipments, f"{SILVER}/shipments")
    write_delta(rejected, f"{QUARANTINE}/purchase_orders")

    for name, path in [
        ("silver.suppliers", f"{SILVER}/suppliers"),
        ("silver.products", f"{SILVER}/products"),
        ("silver.purchase_orders", f"{SILVER}/purchase_orders"),
        ("silver.shipments", f"{SILVER}/shipments"),
        ("quarantine.purchase_orders", f"{QUARANTINE}/purchase_orders"),
    ]:
        print(f"{name}: {spark.read.format('delta').load(path).count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()
