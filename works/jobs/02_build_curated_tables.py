"""Build the first curated Iceberg tables from Kloud Kart source data."""

from pathlib import Path

from pyspark.sql import functions as F

from common.config import DATA_DIR, LOG_DIR
from common.source_readers import read_all_sources
from common.run_logging import get_logger


def prepare_clickstream(df, source_type):
    """Standardise the legacy and platform clickstream columns."""

    if source_type == "legacy":
        customer_id = F.col("customer_id").cast("string")
        event_price = F.col("price_ghs").cast("decimal(12, 2)")
        app_version = F.lit(None).cast("string")

    elif source_type == "platform":
        # Platform uses zero for anonymous customers and pesewas for prices.
        customer_id = (
            F.when(F.col("customer_id") == 0, F.lit(None))
            .otherwise(F.col("customer_id"))
            .cast("string")
        )

        event_price = (
            (F.col("price_pesewas") / F.lit(100))
            .cast("decimal(12, 2)")
        )

        app_version = F.col("app_version")

    else:
        raise ValueError(
            f"Unknown clickstream source type: {source_type}"
        )

    source_event_type = F.col("event_type")

    # Map different source names to a common event vocabulary.
    event_type = (
        F.when(source_event_type == "view", "page_view")
        .when(source_event_type == "cart_add", "add_to_cart")
        .otherwise(source_event_type)
    )

    year = (
        F.col("year").cast("integer")
        if "year" in df.columns
        else F.lit(None).cast("integer")
    )

    month = (
        F.col("month").cast("integer")
        if "month" in df.columns
        else F.lit(None).cast("integer")
    )

    ingest_date = (
        F.col("ingest_date").cast("date")
        if "ingest_date" in df.columns
        else F.lit(None).cast("date")
    )

    return df.select(
        F.col("event_id"),
        F.col("session_id"),
        customer_id.alias("customer_id"),
        F.col("product_id"),
        source_event_type.alias("source_event_type"),
        event_type.alias("event_type"),
        F.col("event_ts"),
        event_price.alias("event_price_ghs"),
        F.col("device"),
        F.col("city"),
        F.col("referrer"),
        F.col("order_id"),
        app_version.alias("app_version"),
        F.lit(source_type).alias("source_type"),
        year.alias("year"),
        month.alias("month"),
        ingest_date.alias("ingest_date"),
    )


def prepare_orders(df, source_type):
    """Standardise customer ID types and identify each order source."""

    return (
        df
        .withColumn(
            "customer_id",
            F.col("customer_id").cast("string"),
        )
        .withColumn(
            "source_type",
            F.lit(source_type),
        )
    )


def write_iceberg_table(df, table_name, logger):
    """Create or replace one curated Iceberg table."""

    full_table_name = f"lake.curated.{table_name}"

    logger.info("Writing Iceberg table: %s", full_table_name)

    (
        df.writeTo(full_table_name)
        .using("iceberg")
        .createOrReplace()
    )

    logger.info("Finished writing: %s", full_table_name)


def run(spark, data_root=DATA_DIR):
    """Build all first-stage curated tables."""

    data_root = Path(data_root)

    if not data_root.is_dir():
        raise FileNotFoundError(
            f"Source data directory does not exist: {data_root}"
        )

    logger = get_logger(
        "stage_02_curated",
        LOG_DIR / "02_build_curated_tables.log",
    )

    logger.info("Starting curated table build.")

    # Read source datasets using the shared readers.
    datasets = read_all_sources(spark, data_root)

    required_datasets = {
        "legacy_clickstream",
        "platform_clickstream",
        "products",
        "promotions",
        "finance_corrections",
    }

    missing = required_datasets - set(datasets)

    if missing:
        raise ValueError(
            f"Required source datasets are missing: {sorted(missing)}"
        )

    # Standardise and combine both clickstream sources.
    legacy_events = prepare_clickstream(
        datasets["legacy_clickstream"],
        "legacy",
    )

    platform_events = prepare_clickstream(
        datasets["platform_clickstream"],
        "platform",
    )

    clickstream_events = legacy_events.unionByName(
        platform_events
    )

    # Combine the available order source groups.
    order_frames = []

    for source_type in ("legacy", "platform"):
        dataset_name = f"{source_type}_orders"

        if dataset_name in datasets:
            order_frames.append(
                prepare_orders(
                    datasets[dataset_name],
                    source_type,
                )
            )

    if not order_frames:
        raise ValueError("No order datasets were found.")

    order_lines = order_frames[0]

    for order_frame in order_frames[1:]:
        order_lines = order_lines.unionByName(order_frame)

    # Create the Iceberg namespace if it does not exist.
    spark.sql(
        "CREATE NAMESPACE IF NOT EXISTS lake.curated"
    )

    tables = {
        "clickstream_events": clickstream_events,
        "order_lines": order_lines,
        "products": datasets["products"],
        "promotions": datasets["promotions"],
        "finance_corrections": datasets["finance_corrections"],
    }

    for table_name, dataframe in tables.items():
        write_iceberg_table(
            dataframe,
            table_name,
            logger,
        )

    logger.info(
        "Curated table build completed. Tables: %s",
        sorted(tables),
    )

    return {
        "tables": sorted(tables),
        "status": "prepared_for_verification",
    }
