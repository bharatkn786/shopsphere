%python
"""Validate the cleaned Silver tables and publish a compact job result."""

import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window


VALID_ORDER_STATUSES = ("PLACED", "SHIPPED", "DELIVERED", "CANCELLED")
VALID_PAYMENT_STATUSES = ("SUCCESS", "PENDING", "FAILED")


def validate_data(catalog):
    spark = SparkSession.builder.getOrCreate()

    customers = spark.table(f"{catalog}.silver.customers")
    products = spark.table(f"{catalog}.silver.products")
    orders = spark.table(f"{catalog}.silver.orders")
    order_items = spark.table(f"{catalog}.silver.order_items")
    payments = spark.table(f"{catalog}.silver.payments")
    returns = spark.table(f"{catalog}.silver.returns")

    checks = []

    def check(name, invalid_rows):
        """Count failing rows; duplicate checks pass the excess row count."""
        invalid_count = invalid_rows.count()
        checks.append((name, invalid_count))

    def duplicate_rows(dataframe, key):
        # Count each duplicate occurrence beyond the first, not duplicate groups.
        return dataframe.withColumn(
            "_duplicate_number", row_number().over(Window.partitionBy(key).orderBy(key))
        ).filter(col("_duplicate_number") > 1)

    # Identifier completeness and uniqueness.
    for label, dataframe, key in (
        ("Customers", customers, "customer_id"),
        ("Products", products, "product_id"),
        ("Orders", orders, "order_id"),
        ("Order items", order_items, "order_item_id"),
        ("Payments", payments, "payment_id"),
        ("Returns", returns, "return_id"),
    ):
        check(f"{label}: missing {key}", dataframe.filter(col(key).isNull()))
        check(f"{label}: duplicate {key} rows", duplicate_rows(dataframe, key))

    check("Products: invalid price", products.filter(col("price").isNull() | (col("price") <= 0)))

    check(
        "Orders: invalid customer reference",
        orders.join(customers.select("customer_id"), on="customer_id", how="left_anti"),
    )
    check(
        "Orders: invalid status",
        orders.filter(col("status").isNull() | (~col("status").isin(*VALID_ORDER_STATUSES))),
    )

    check(
        "Order items: invalid order reference",
        order_items.join(orders.select("order_id"), on="order_id", how="left_anti"),
    )
    check(
        "Order items: invalid product reference",
        order_items.join(products.select("product_id"), on="product_id", how="left_anti"),
    )
    check(
        "Order items: invalid quantity",
        order_items.filter(col("quantity").isNull() | (col("quantity") <= 0)),
    )
    check(
        "Order items: invalid unit price",
        order_items.filter(col("unit_price").isNull() | (col("unit_price") <= 0)),
    )

    check(
        "Payments: invalid order reference",
        payments.join(orders.select("order_id"), on="order_id", how="left_anti"),
    )
    check(
        "Payments: invalid amount",
        payments.filter(col("amount").isNull() | (col("amount") < 0)),
    )
    check(
        "Payments: invalid status",
        payments.filter(
            col("payment_status").isNull()
            | (~col("payment_status").isin(*VALID_PAYMENT_STATUSES))
        ),
    )

    check(
        "Returns: invalid order reference",
        returns.join(orders.select("order_id"), on="order_id", how="left_anti"),
    )
    check(
        "Returns: invalid refund amount",
        returns.filter(col("refund_amount").isNull() | (col("refund_amount") < 0)),
    )

    print("\n========== VALIDATION REPORT ==========")
    for name, invalid_count in checks:
        print(f"{name}: {invalid_count}")

    total_invalid = sum(invalid_count for _, invalid_count in checks)
    validation_status = "PASSED" if total_invalid == 0 else "FAILED"
    print(f"Total validation failures: {total_invalid}")
    print(f"Overall validation status: {validation_status}")

    dbutils.jobs.taskValues.set(key="validation_status", value=validation_status)
    dbutils.jobs.taskValues.set(key="total_invalid", value=total_invalid)


if __name__ == "__main__":
    catalog = sys.argv[1]
    validate_data(catalog)