
"""Profile Kloud Kart source data without modifying raw files."""

from pathlib import Path

from pyspark.sql import functions as F

from common.config import DATA_DIR, LOG_DIR
from common.source_readers import read_all_sources
from common.validation import duplicate_key_summary
from common.run_logging import run_log


PROFILE_SETTINGS = {
    "legacy_clickstream": {
        "key_columns": ["event_id"],
        "distribution_column": "event_type",
        "partition_columns": ["year", "month"],
    },
    "platform_clickstream": {
        "key_columns": ["event_id"],
        "distribution_column": "event_type",
        "partition_columns": ["ingest_date"],
    },
    "legacy_orders": {
        "key_columns": ["order_id", "line_no"],
        "distribution_column": "status",
        "partition_columns": ["export_date"],
    },
    "platform_orders": {
        "key_columns": ["order_id", "line_no"],
        "distribution_column": "status",
        "partition_columns": ["export_date"],
    },
    "products": {
        "key_columns": ["product_id"],
        "distribution_column": "category",
    },
    "promotions": {
        "key_columns": ["promo_code"],
        "distribution_column": "category",
    },
    "finance_corrections": {
        "key_columns": ["order_id", "line_no"],
        "distribution_column": "reason",
    },
}


def profile_dataset(
    spark,
    name,
    df,
    logger,
    key_columns=None,
    distribution_column=None,
    partition_columns=None,
):
    """Profile record counts, nulls, duplicates and distributions."""

    logger.info("Profiling dataset: %s", name)

    # Validate the distribution column before running Spark actions.
    if distribution_column and distribution_column not in df.columns:
        raise ValueError(
            f"{name} does not contain column {distribution_column}"
        )

    # Count records and null values in one Spark action.
    expressions = [F.count("*").alias("record_count")]

    for column in df.columns:
        expressions.append(
            F.count(
                F.when(F.col(column).isNull(), 1)
            ).alias(f"null_{column}")
        )

    summary = df.agg(*expressions).first().asDict()
    record_count = summary.pop("record_count")

    null_counts = {
        column: summary[f"null_{column}"]
        for column in df.columns
    }

    logger.info("%s record count: %s", name, record_count)

    for column, count in null_counts.items():
        if count:
            logger.info(
                "%s nulls in %s: %s",
                name,
                column,
                count,
            )

    # Report duplicate keys without removing records.
    duplicate_summary = None

    if key_columns:
        duplicate_summary = duplicate_key_summary(df, key_columns)

        logger.info(
            "%s duplicate key summary: %s",
            name,
            duplicate_summary,
        )

    # Inspect important value distributions using Spark SQL.
    if distribution_column:
        view_name = f"profile_{name}"
        df.createOrReplaceTempView(view_name)

        distribution = spark.sql(
            f"""
            SELECT
                `{distribution_column}` AS value,
                COUNT(*) AS record_count
            FROM `{view_name}`
            GROUP BY `{distribution_column}`
            ORDER BY record_count DESC
            LIMIT 30
            """
        )

        logger.info(
            "%s distribution of %s:",
            name,
            distribution_column,
        )

        for row in distribution.collect():
            logger.info(
                "Value=%s Record_count=%s",
                row["value"],
                row["record_count"],
            )

        spark.catalog.dropTempView(view_name)

    # Inspect available source partition columns.
    if partition_columns:
        available = [
            column
            for column in partition_columns
            if column in df.columns
        ]

        if available:
            logger.info(
                "%s partition distribution: %s",
                name,
                available,
            )

            partition_counts = (
                df.groupBy(*available)
                .count()
                .orderBy(*available)
                .limit(50)
                .collect()
            )

            for row in partition_counts:
                logger.info(
                    "Partition=%s Record_count=%s",
                    {
                        column: row[column]
                        for column in available
                    },
                    row["count"],
                )

    return {
        "dataset": name,
        "record_count": record_count,
        "null_counts": null_counts,
        "duplicate_keys": duplicate_summary,
    }


def run(spark, data_root=DATA_DIR, log_folder=None):
    """Profile all expected source datasets and return their summaries."""

    data_root = Path(data_root)

    with run_log(
        "profile_source_data",
        log_folder=log_folder or LOG_DIR,
        data_root=str(data_root),
    ) as logger:

        if not data_root.is_dir():
            raise FileNotFoundError(
                f"Source data directory does not exist: {data_root}"
            )

        logger.info("Starting source data profiling.")

        # Read source datasets using the shared readers.
        datasets = read_all_sources(spark, data_root)

        # Check that every expected dataset was returned.
        missing_datasets = (
            set(PROFILE_SETTINGS) - set(datasets)
        )

        unexpected_datasets = (
            set(datasets) - set(PROFILE_SETTINGS)
        )

        if missing_datasets:
            raise ValueError(
                f"Expected source datasets are missing: "
                f"{sorted(missing_datasets)}"
            )

        if unexpected_datasets:
            raise ValueError(
                f"Unexpected source datasets found: "
                f"{sorted(unexpected_datasets)}"
            )

        results = {}

        for name, settings in PROFILE_SETTINGS.items():
            results[name] = profile_dataset(
                spark=spark,
                name=name,
                df=datasets[name],
                logger=logger,
                **settings,
            )

        logger.info("Source data profiling completed.")

        return results
