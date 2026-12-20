
import csv
import random
from pathlib import Path
from datetime import date, timedelta

random.seed(42)

OUTPUT = Path("data/batch_01")
OUTPUT.mkdir(parents=True, exist_ok=True)


def save_csv(filename, rows):
    if not rows:
        return

    with open(OUTPUT / filename, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    print(f"Created {filename}: {len(rows)} records")


# 1. Customers
cities = ["Delhi", "Mumbai", "Hisar", "Pune", "Bangalore"]

customers = [
    {
        "customer_id": f"C{i:03}",
        "name": f"Customer_{i}",
        "city": random.choice(cities),
        "registration_date": str(
            date.today() - timedelta(days=random.randint(30, 700))
        )
    }
    for i in range(1, 101)
]

# 2. Products
categories = ["Electronics", "Clothing", "Books", "Home", "Accessories"]

products = [
    {
        "product_id": f"P{i:03}",
        "product_name": f"Product_{i}",
        "category": random.choice(categories),
        "price": -500 if i == 1 else round(random.uniform(100, 50000), 2)
    }
    for i in range(1, 31)
]

# 3. Orders
orders = []

for i in range(1, 501):
    orders.append({
        "order_id": f"O{i:04}",
        "customer_id": random.choice(customers)["customer_id"],
        "order_date": str(
            date.today() - timedelta(days=random.randint(0, 90))
        ),
        "status": random.choice(
            ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED"]
        )
    })

# 4. Order Items
order_items = []
order_totals = {}

for order in orders:
    total = 0

    for _ in range(random.randint(1, 3)):
        product = random.choice(products)
        quantity = random.randint(1, 4)

        item_total = product["price"] * quantity
        total += item_total

        order_items.append({
            "order_item_id": f"OI{len(order_items) + 1:05}",
            "order_id": order["order_id"],
            "product_id": product["product_id"],
            "quantity": quantity,
            "unit_price": product["price"]
        })

    order_totals[order["order_id"]] = round(total, 2)

# 5. Payments
payments = []

for i, order in enumerate(orders, start=1):
    payments.append({
        "payment_id": f"PAY{i:04}",
        "order_id": order["order_id"],
        "amount": order_totals[order["order_id"]],
        "payment_status": random.choice(
            ["SUCCESS", "SUCCESS", "PENDING", "FAILED"]
        )
    })

# 6. Returns
delivered_orders = [
    order for order in orders
    if order["status"] == "DELIVERED"
]

selected_returns = random.sample(
    delivered_orders,
    min(75, len(delivered_orders))
)

returns = []

for i, order in enumerate(selected_returns, start=1):
    returns.append({
        "return_id": f"R{i:04}",
        "order_id": order["order_id"],
        "reason": random.choice(
            ["Damaged", "Wrong product", "Not satisfied"]
        ),
        "refund_amount": round(
            order_totals[order["order_id"]] *
            random.uniform(0.2, 1.0), 2
        )
    })

# Save all datasets
save_csv("customers.csv", customers)
save_csv("products.csv", products)
save_csv("orders.csv", orders)
save_csv("order_items.csv", order_items)
save_csv("payments.csv", payments)
save_csv("returns.csv", returns)

print("\nAll ShopSphere datasets generated successfully!")
