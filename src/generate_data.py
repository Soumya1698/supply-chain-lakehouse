import argparse
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

COUNTRIES = ["India", "China", "Germany", "USA", "Vietnam", "Mexico"]
CATEGORIES = ["Electronics", "Packaging", "Raw Materials", "Machinery Parts", "Consumables"]
STATUSES = ["OPEN", "SHIPPED", "DELIVERED", "CANCELLED"]
CARRIERS = ["BlueDart", "DHL", "Maersk", "FedEx"]
START = date(2025, 1, 1)


def make_suppliers(n):
    return [
        {
            "supplier_id": f"S{i:04d}",
            "supplier_name": f"Supplier {i:04d}",
            "country": random.choice(COUNTRIES),
            "lead_time_days": random.randint(3, 45),
            "rating": round(random.uniform(2.5, 5.0), 1),
        }
        for i in range(1, n + 1)
    ]


def make_products(n):
    rows = []
    for i in range(1, n + 1):
        category = random.choice(CATEGORIES)
        rows.append(
            {
                "product_id": f"P{i:05d}",
                "product_name": f"{category} item {i}",
                "category": category,
                "unit_cost": round(random.uniform(5, 500), 2),
            }
        )
    return rows


def make_orders(n, suppliers, products):
    rows = []
    for i in range(1, n + 1):
        product = random.choice(products)
        qty = random.randint(10, 1000)
        status = random.choice(STATUSES)
        row = {
            "po_id": f"PO{i:07d}",
            "supplier_id": random.choice(suppliers)["supplier_id"],
            "product_id": product["product_id"],
            "order_date": (START + timedelta(days=random.randint(0, 700))).isoformat(),
            "quantity": qty,
            "unit_price": round(product["unit_cost"] * random.uniform(0.9, 1.3), 2),
            "status": status,
        }
        # Deliberately dirty ~8% of rows
        r = random.random()
        if r < 0.02:
            row["quantity"] = -qty
        elif r < 0.05:
            row["order_date"] = ""
        elif r < 0.08:
            row["status"] = status.title()
        rows.append(row)
    # Add ~1% exact duplicates, then shuffle
    rows.extend(dict(d) for d in random.sample(rows, k=len(rows) // 100))
    random.shuffle(rows)
    return rows


def make_shipments(orders):
    seen, rows = set(), []
    for o in orders:
        status = o["status"].upper()
        if o["po_id"] in seen or not o["order_date"] or status not in ("SHIPPED", "DELIVERED"):
            continue
        seen.add(o["po_id"])
        ship = date.fromisoformat(o["order_date"]) + timedelta(days=random.randint(1, 10))
        delivered = status == "DELIVERED"
        rows.append(
            {
                "shipment_id": f"SH{len(rows) + 1:07d}",
                "po_id": o["po_id"],
                "carrier": random.choice(CARRIERS),
                "ship_date": ship.isoformat(),
                "delivery_date": (ship + timedelta(days=random.randint(2, 30))).isoformat() if delivered else None,
                "delivered_qty": abs(int(o["quantity"])) if delivered else None,
            }
        )
    return rows


def write_csv(path, rows):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_jsonl(path, rows):
    with open(path, "w") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")


def main():
    parser = argparse.ArgumentParser(description="Generate raw supply chain files")
    parser.add_argument("--out", default="data/landing")
    parser.add_argument("--orders", type=int, default=50000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    random.seed(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    suppliers = make_suppliers(200)
    products = make_products(500)
    orders = make_orders(args.orders, suppliers, products)
    shipments = make_shipments(orders)

    write_csv(out / "suppliers.csv", suppliers)
    write_csv(out / "products.csv", products)
    write_csv(out / "purchase_orders.csv", orders)
    write_jsonl(out / "shipments.jsonl", shipments)
    print(f"Wrote {len(suppliers)} suppliers, {len(products)} products, "
          f"{len(orders)} purchase orders, {len(shipments)} shipments to {out}")


if __name__ == "__main__":
    main()
