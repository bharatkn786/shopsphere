%python
"""Simple business summaries built from the Silver tables."""

from pyspark import pipelines as dp
from pyspark.sql.functions import coalesce, col, lit, sum as sum_value


catalog = spark.conf.get("bundle_catalog")


# One row per order, with item total, payment total and refund total.
@dp.materialized_view(name="order_summary")
def order_summary():
    orders = spark.read.table(f"{catalog}.silver.orders")

    item_totals = (
        spark.read.table(f"{catalog}.silver.order_items")
        .withColumn("line_total", col("quantity") * col("unit_price"))
        .groupBy("order_id")
        .agg(sum_value("line_total").alias("items_total"))
    )

    payment_totals = (
        spark.read.table(f"{catalog}.silver.payments")
        .groupBy("order_id")
        .agg(sum_value("amount").alias("payments_total"))
    )

    refund_totals = (
        spark.read.table(f"{catalog}.silver.returns")
        .groupBy("order_id")
        .agg(sum_value("refund_amount").alias("refunds_total"))
    )

    return (
        orders.join(item_totals, "order_id", "left")
        .join(payment_totals, "order_id", "left")
        .join(refund_totals, "order_id", "left")
        .select(
            "order_id",
            "customer_id",
            "order_date",
            "status",
            coalesce(col("items_total"), lit(0)).alias("items_total"),
            coalesce(col("payments_total"), lit(0)).alias("payments_total"),
            coalesce(col("refunds_total"), lit(0)).alias("refunds_total"),
        )
    )


# One row per product, showing units sold and gross sales value.
@dp.materialized_view(name="product_sales")
def product_sales():
    items = spark.read.table(f"{catalog}.silver.order_items")
    products = spark.read.table(f"{catalog}.silver.products")

    return (
        items.join(products, "product_id", "inner")
        .withColumn("line_total", col("quantity") * col("unit_price"))
        .groupBy("product_id", "product_name", "category")
        .agg(
            sum_value("quantity").alias("units_sold"),
            sum_value("line_total").alias("gross_sales"),
        )
    )