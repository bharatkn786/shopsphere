
from pyspark.sql import SparkSession
import sys


def ingest_dataset(dataset):

    spark = SparkSession.builder.getOrCreate()

    base_path = "/Volumes/workspace/bronze/shopsphere_files"

    source_path = f"{base_path}/{dataset}/"
    schema_path = f"{base_path}/schemas/{dataset}/"
    checkpoint_path = f"{base_path}/checkpoints/{dataset}/"

    target_table = f"workspace.bronze.{dataset}"

    # Read CSV files using Auto Loader
    stream_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .load(source_path)
    )

    # Write data into Bronze Delta table
    query = (
        stream_df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    print(f"{dataset} ingestion completed!")


if __name__ == "__main__":

    if len(sys.argv) < 2:
        raise ValueError("Please provide a dataset name.")

    dataset = sys.argv[1]

    allowed_datasets = [
        "customers",
        "products",
        "orders",
        "order_items",
        "payments",
        "returns"
    ]

    if dataset not in allowed_datasets:
        raise ValueError(f"Unsupported dataset: {dataset}")

    ingest_dataset(dataset)
