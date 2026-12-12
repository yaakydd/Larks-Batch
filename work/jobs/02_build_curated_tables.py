"""Build the cleaned source datasets and store them as Iceberg tables."""

from pathlib import Path

from pyspark.sql import functions as F

from common.config import DATA_DIR, LOG_DIR
from common.source_readers import read_all_sources
from common.run_logging import get_logger


def prepare_clickstream(df, source_type):
    """Standardise legacy and platform clickstream records."""

    if source_type == "legacy":
        customer_id = F.col("customer_id").cast("string")
        event_price = F.col("price_ghs").cast("decimal(12,2)")
        app_version = F.lit(None).cast("string")

        year = F.col("year").cast("int")
        month = F.col("month").cast("int")
        ingest_date = F.lit(None).cast("date")

    elif source_type == "platform":
        customer_id = (
            F.when(F.col("customer_id") == 0, F.lit(None))
            .otherwise(F.col("customer_id"))
            .cast("string")
        )

        # Convert integer pesewas using decimal arithmetic.
        event_price = (
            F.col("price_pesewas").cast("decimal(12,0)")
            / F.lit(100).cast("decimal(3,0)")
        ).cast("decimal(12,2)")

        app_version = F.col("app_version")
        year = F.lit(None).cast("int")
        month = F.lit(None).cast("int")
        ingest_date = F.col("ingest_date").cast("date")

    else:
        raise ValueError(f"Unknown clickstream source type: {source_type}")

    source_event_type = F.col("event_type")

    event_type = (
        F.when(source_event_type == "view", "page_view")
        .when(source_event_type == "cart_add", "add_to_cart")
        .otherwise(source_event_type)
    )

    prepared = df.select(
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

    # Keep records with missing timestamps visible. Their event_month is null,
    # so they cannot be selected by a normal business-month reprocess.
    return prepared.withColumn(
        "event_month",
        F.trunc(F.to_date("event_ts"), "month"),
    )


def prepare_orders(df, source_type):
    """Standardise the customer ID and identify the source platform."""

    prepared = (
        df.withColumn("customer_id", F.col("customer_id").cast("string"))
        .withColumn("source_type", F.lit(source_type))
    )

    # Retain orders with missing timestamps; order_month will be null and
    # those records must be identified by data-quality checks.
    return prepared.withColumn(
        "order_month",
        F.trunc(F.to_date("order_ts"), "month"),
    )


def write_iceberg_table(df, table_name, logger, partition_column=None):
    """Create or replace an Iceberg table, optionally partitioned by month."""

    writer = df.writeTo(
        f"lake.curated.{table_name}"
    ).using("iceberg")

    if partition_column:
        writer = writer.partitionedBy(partition_column)

    writer.createOrReplace()

    logger.info(
        "Created or replaced Iceberg table lake.curated.%s",
        table_name,
    )


def run(spark, data_root=DATA_DIR):
    """Build the curated tables from the supplied source records."""

    data_root = Path(data_root)

    if not data_root.exists():
        raise FileNotFoundError(
            f"Source data directory does not exist: {data_root}"
        )

    logger = get_logger(
        "02_build_curated_tables",
        LOG_DIR / "02_build_curated_tables.log",
    )

    logger.info("Starting curated table build.")

    sources = read_all_sources(spark, data_root)

    required_sources = (
        "legacy_clickstream",
        "platform_clickstream",
        "products",
        "promotions",
        "finance_corrections",
    )

    missing_sources = [
        name for name in required_sources
        if sources.get(name) is None
    ]

    if missing_sources:
        raise ValueError(
            "Required source datasets are missing: "
            + ", ".join(missing_sources)
        )

    legacy_clickstream = prepare_clickstream(
        sources["legacy_clickstream"],
        "legacy",
    )
    platform_clickstream = prepare_clickstream(
        sources["platform_clickstream"],
        "platform",
    )
    clickstream = legacy_clickstream.unionByName(
        platform_clickstream
    )

    order_frames = []

    for source_type in ("legacy", "platform"):
        source_name = f"{source_type}_orders"
        source_df = sources.get(source_name)

        if source_df is not None:
            order_frames.append(
                prepare_orders(source_df, source_type)
            )

    if not order_frames:
        raise ValueError("No order datasets were found.")

    orders = order_frames[0]

    for order_frame in order_frames[1:]:
        orders = orders.unionByName(order_frame)

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.curated")

    # These writes are separate Iceberg operations, not one multi-table
    # transaction. If a later write fails, rerun the full build before
    # proceeding to Stage 03.
    write_iceberg_table(
        clickstream,
        "clickstream_events",
        logger,
        partition_column="event_month",
    )
    write_iceberg_table(
        orders,
        "order_lines",
        logger,
        partition_column="order_month",
    )
    write_iceberg_table(
        sources["products"],
        "products",
        logger,
    )
    write_iceberg_table(
        sources["promotions"],
        "promotions",
        logger,
    )
    write_iceberg_table(
        sources["finance_corrections"],
        "finance_corrections",
        logger,
    )

    logger.info("Curated table build completed.")

    return {
        "clickstream_events": clickstream,
        "order_lines": orders,
        "products": sources["products"],
        "promotions": sources["promotions"],
        "finance_corrections": sources["finance_corrections"],
    }