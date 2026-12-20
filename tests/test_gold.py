from datetime import date

from lakehouse.gold import monthly_spend_by_category, supplier_performance

ORDERS = (
    "po_id string, supplier_id string, product_id string, order_date date, "
    "quantity int, unit_price double, status string"
)
SUPPLIERS = "supplier_id string, supplier_name string, country string, lead_time_days int"
SHIPMENTS = "po_id string, delivery_date date"
PRODUCTS = "product_id string, category string"


def test_on_time_rate_counts_only_delivered_orders(spark):
    suppliers = spark.createDataFrame([("S1", "Acme", "India", 10)], SUPPLIERS)
    orders = spark.createDataFrame(
        [
            ("PO1", "S1", "P1", date(2026, 1, 1), 10, 2.0, "DELIVERED"),
            ("PO2", "S1", "P1", date(2026, 1, 1), 10, 2.0, "DELIVERED"),
            ("PO3", "S1", "P1", date(2026, 1, 1), 10, 2.0, "OPEN"),
        ],
        ORDERS,
    )
    shipments = spark.createDataFrame(
        [("PO1", date(2026, 1, 9)), ("PO2", date(2026, 1, 16))], SHIPMENTS
    )
    row = supplier_performance(suppliers, orders, shipments).collect()[0]
    assert row.total_orders == 3
    assert row.delivered_orders == 2
    assert row.total_order_value == 60.0
    assert row.on_time_rate == 0.5


def test_cancelled_orders_are_excluded_from_spend(spark):
    products = spark.createDataFrame([("P1", "Packaging")], PRODUCTS)
    orders = spark.createDataFrame(
        [
            ("PO1", "S1", "P1", date(2026, 1, 5), 10, 2.0, "OPEN"),
            ("PO2", "S1", "P1", date(2026, 1, 6), 100, 5.0, "CANCELLED"),
        ],
        ORDERS,
    )
    rows = monthly_spend_by_category(orders, products).collect()
    assert len(rows) == 1
    assert rows[0].order_count == 1
    assert rows[0].total_spend == 20.0


def test_spend_is_grouped_by_month(spark):
    products = spark.createDataFrame([("P1", "Packaging")], PRODUCTS)
    orders = spark.createDataFrame(
        [
            ("PO1", "S1", "P1", date(2026, 1, 5), 10, 2.0, "OPEN"),
            ("PO2", "S1", "P1", date(2026, 2, 9), 10, 2.0, "SHIPPED"),
        ],
        ORDERS,
    )
    rows = monthly_spend_by_category(orders, products).collect()
    assert [r.order_month for r in rows] == [date(2026, 1, 1), date(2026, 2, 1)]
