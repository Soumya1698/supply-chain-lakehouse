from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.silver import write_delta

SILVER = "data/lakehouse/silver"
GOLD = "data/lakehouse/gold"


def supplier_performance(suppliers: DataFrame, orders: DataFrame, shipments: DataFrame) -> DataFrame:
    deliveries = shipments.select("po_id", "delivery_date")
    supplier_info = suppliers.select("supplier_id", "supplier_name", "country", "lead_time_days")

    joined = (
        orders.filter(F.col("status") != "CANCELLED")
        .join(deliveries, "po_id", "left")
        .join(supplier_info, "supplier_id", "left")
        .withColumn("order_value", F.col("quantity") * F.col("unit_price"))
        .withColumn("days_to_deliver", F.datediff("delivery_date", "order_date"))
        .withColumn(
            "on_time",
            F.when(F.col("delivery_date").isNull(), F.lit(None)).otherwise(
                (F.col("days_to_deliver") <= F.col("lead_time_days")).cast("int")
            ),
        )
    )
    return joined.groupBy("supplier_id", "supplier_name", "country").agg(
        F.count("po_id").alias("total_orders"),
        F.round(F.sum("order_value"), 2).alias("total_order_value"),
        F.count("delivery_date").alias("delivered_orders"),
        F.round(F.avg("days_to_deliver"), 1).alias("avg_days_to_deliver"),
        F.round(F.avg("on_time"), 3).alias("on_time_rate"),
    )


def monthly_spend_by_category(orders: DataFrame, products: DataFrame) -> DataFrame:
    return (
        orders.filter(F.col("status") != "CANCELLED")
        .join(products.select("product_id", "category"), "product_id", "left")
        .withColumn("order_month", F.trunc("order_date", "month"))
        .withColumn("order_value", F.col("quantity") * F.col("unit_price"))
        .groupBy("order_month", "category")
        .agg(
            F.count("po_id").alias("order_count"),
            F.sum("quantity").alias("units_ordered"),
            F.round(F.sum("order_value"), 2).alias("total_spend"),
        )
        .orderBy("order_month", "category")
    )


def read_silver(spark: SparkSession, table: str) -> DataFrame:
    return spark.read.format("delta").load(f"{SILVER}/{table}")


def main() -> None:
    from lakehouse.spark_session import get_spark
    spark = get_spark("gold")
    spark.sparkContext.setLogLevel("WARN")

    suppliers = read_silver(spark, "suppliers")
    products = read_silver(spark, "products")
    orders = read_silver(spark, "purchase_orders")
    shipments = read_silver(spark, "shipments")

    performance = supplier_performance(suppliers, orders, shipments)
    spend = monthly_spend_by_category(orders, products)

    write_delta(performance, f"{GOLD}/supplier_performance")
    write_delta(spend, f"{GOLD}/monthly_spend_by_category")

    for table in ["supplier_performance", "monthly_spend_by_category"]:
        print(f"gold.{table}: {spark.read.format('delta').load(f'{GOLD}/{table}').count()} rows")

    spark.read.format("delta").load(f"{GOLD}/supplier_performance").orderBy(
        F.desc("total_order_value")
    ).show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
