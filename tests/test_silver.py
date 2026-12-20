from datetime import date, datetime

from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from lakehouse.silver import clean_purchase_orders

COLUMNS = ["po_id", "supplier_id", "product_id", "order_date", "quantity", "unit_price", "status"]
SCHEMA = StructType(
    [StructField(c, StringType()) for c in COLUMNS] + [StructField("_ingested_at", TimestampType())]
)


def good(po_id="PO1", **overrides):
    row = {
        "po_id": po_id,
        "supplier_id": "S0001",
        "product_id": "P00001",
        "order_date": "2026-01-15",
        "quantity": "100",
        "unit_price": "9.50",
        "status": "OPEN",
    }
    row.update(overrides)
    return row


def run(spark, *rows):
    data = [tuple(r[c] for c in COLUMNS) + (datetime(2026, 12, 20, 10, 0, 0),) for r in rows]
    valid, rejected = clean_purchase_orders(spark.createDataFrame(data, SCHEMA))
    return valid.collect(), rejected.collect()


def test_valid_row_is_typed(spark):
    valid, rejected = run(spark, good())
    assert len(valid) == 1 and rejected == []
    row = valid[0]
    assert row.order_date == date(2026, 1, 15)
    assert row.quantity == 100
    assert row.unit_price == 9.5


def test_status_is_trimmed_and_uppercased(spark):
    valid, _ = run(spark, good(status=" Delivered "))
    assert valid[0].status == "DELIVERED"


def test_duplicates_are_removed(spark):
    valid, _ = run(spark, good("PO1"), good("PO1"), good("PO2"))
    assert sorted(r.po_id for r in valid) == ["PO1", "PO2"]


def test_blank_order_date_is_quarantined(spark):
    valid, rejected = run(spark, good(order_date=""))
    assert valid == []
    assert rejected[0].reject_reason == "missing_order_date"


def test_negative_quantity_is_quarantined(spark):
    valid, rejected = run(spark, good(quantity="-5"))
    assert valid == []
    assert rejected[0].reject_reason == "invalid_quantity"


def test_non_numeric_quantity_does_not_crash(spark):
    valid, rejected = run(spark, good(quantity="abc"))
    assert valid == []
    assert rejected[0].reject_reason == "invalid_quantity"
