%python
"""Simple Silver tables: read Bronze, remove bad rows and duplicates."""

from pyspark import pipelines as dp
from pyspark.sql.functions import col


catalog = spark.conf.get("bundle_catalog")


# Customers: keep one row for each customer ID.
@dp.materialized_view(name="customers")  # means Treat this function as a table in my pipeline.
def silver_customers():
    return (
        spark.read.table(f"{catalog}.bronze.customers")
        .filter(col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
    )


# Products: keep products with a real ID and a positive price.
@dp.materialized_view(name="products")
def silver_products():
    return (
        spark.read.table(f"{catalog}.bronze.products")
        .filter(col("product_id").isNotNull() & (col("price") > 0))
        .dropDuplicates(["product_id"])
    )


# Orders: keep one row per order and only keep known customers.
@dp.materialized_view(name="orders")
def silver_orders():
    orders = (
        spark.read.table(f"{catalog}.bronze.orders")
        .filter(col("order_id").isNotNull())
        .dropDuplicates(["order_id"])
    )
    customers = dp.read("customers").select("customer_id")
    return orders.join(customers, on="customer_id", how="inner")


# Order items: keep positive quantities and known orders and products.
@dp.materialized_view(name="order_items")
def silver_order_items():
    items = (
        spark.read.table(f"{catalog}.bronze.order_items")
        .filter(
            col("order_item_id").isNotNull()
            & (col("quantity") > 0)
            & (col("unit_price") > 0)
        )
        .dropDuplicates(["order_item_id"])
    )
    orders = dp.read("orders").select("order_id")
    products = dp.read("products").select("product_id")
    return items.join(orders, "order_id", "inner").join(products, "product_id", "inner")


# Payments: keep non-negative payments linked to a known order.
@dp.materialized_view(name="payments")
def silver_payments():
    payments = (
        spark.read.table(f"{catalog}.bronze.payments")
        .filter(col("payment_id").isNotNull() & (col("amount") >= 0))
        .dropDuplicates(["payment_id"])
    )
    orders = dp.read("orders").select("order_id")
    return payments.join(orders, on="order_id", how="inner")


# Returns: keep non-negative refunds linked to a known order.
@dp.materialized_view(name="returns")
def silver_returns():
    returns = (
        spark.read.table(f"{catalog}.bronze.returns")
        .filter(col("return_id").isNotNull() & (col("refund_amount") >= 0))
        .dropDuplicates(["return_id"])
    )
    orders = dp.read("orders").select("order_id")
    return returns.join(orders, on="order_id", how="inner")