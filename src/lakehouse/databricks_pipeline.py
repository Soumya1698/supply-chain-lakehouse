"""Bronze -> Silver -> Gold on Databricks, writing Unity Catalog tables."""
import uuid

from pyspark.sql import DataFrame, SparkSession

from lakehouse.bronze import SOURCES, add_metadata, read_raw
from lakehouse.gold import monthly_spend_by_category, supplier_performance
from lakehouse.silver import (
    clean_products,
    clean_purchase_orders,
    clean_shipments,
    clean_suppliers,
)

CATALOG = "workspace"
LANDING = f"/Volumes/{CATALOG}/landing/raw"


def full_name(schema: str, table: str) -> str:
    return f"{CATALOG}.{schema}.{table}"


def read(spark: SparkSession, schema: str, table: str) -> DataFrame:
    return spark.table(full_name(schema, table))


def save(df: DataFrame, schema: str, table: str, mode: str) -> None:
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.saveAsTable(full_name(schema, table))


def run_bronze(spark: SparkSession) -> str:
    batch_id = uuid.uuid4().hex[:8]
    for table, (fmt, filename) in SOURCES.items():
        raw = read_raw(spark, fmt, f"{LANDING}/{filename}")
        save(add_metadata(raw, batch_id), "bronze", table, "append")
    return batch_id


def run_silver(spark: SparkSession) -> None:
    orders, rejected = clean_purchase_orders(read(spark, "bronze", "purchase_orders"))
    save(clean_suppliers(read(spark, "bronze", "suppliers")), "silver", "suppliers", "overwrite")
    save(clean_products(read(spark, "bronze", "products")), "silver", "products", "overwrite")
    save(orders, "silver", "purchase_orders", "overwrite")
    save(clean_shipments(read(spark, "bronze", "shipments")), "silver", "shipments", "overwrite")
    save(rejected, "quarantine", "purchase_orders", "overwrite")


def run_gold(spark: SparkSession) -> None:
    suppliers = read(spark, "silver", "suppliers")
    products = read(spark, "silver", "products")
    orders = read(spark, "silver", "purchase_orders")
    shipments = read(spark, "silver", "shipments")
    save(supplier_performance(suppliers, orders, shipments), "gold", "supplier_performance", "overwrite")
    save(monthly_spend_by_category(orders, products), "gold", "monthly_spend_by_category", "overwrite")


def run(spark: SparkSession) -> None:
    batch_id = run_bronze(spark)
    run_silver(spark)
    run_gold(spark)
    print(f"Batch {batch_id} complete")
    for schema, table in [
        ("bronze", "suppliers"), ("bronze", "products"), ("bronze", "purchase_orders"), ("bronze", "shipments"),
        ("silver", "suppliers"), ("silver", "products"), ("silver", "purchase_orders"), ("silver", "shipments"),
        ("quarantine", "purchase_orders"),
        ("gold", "supplier_performance"), ("gold", "monthly_spend_by_category"),
    ]:
        print(f"{full_name(schema, table)}: {read(spark, schema, table).count()} rows")
