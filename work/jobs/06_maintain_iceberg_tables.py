
#!/usr/bin/env python3
"""Maintain the Kloud Kart curated Iceberg tables."""

import time

from common.config import LOG_DIR
from common.run_logging import get_logger


# All tables created by the preceding build stages.
CURATED_TABLES = (
    "lake.curated.clickstream_events",
    "lake.curated.order_lines",
    "lake.curated.products",
    "lake.curated.promotions",
    "lake.curated.finance_corrections",
    "lake.curated.order_lines_corrected",
    "lake.curated.finance_correction_audit",
    "lake.curated.promotion_daily_performance",
    "lake.curated.promotion_comparison",
)


# Focus compaction on the larger analytical tables.
# Small reference and audit tables do not automatically need compaction.
TABLES_TO_COMPACT = (
    "lake.curated.clickstream_events",
    "lake.curated.order_lines",
    "lake.curated.order_lines_corrected",
    "lake.curated.promotion_daily_performance",
    "lake.curated.promotion_comparison",
)


def validate_options(
    snapshot_retention_days,
    retain_last,
    table_names,
):
    """Check maintenance settings before executing any operation."""

    if not isinstance(snapshot_retention_days, int):
        raise TypeError("snapshot_retention_days must be an integer.")

    if snapshot_retention_days < 1:
        raise ValueError(
            "snapshot_retention_days must be at least 1."
        )

    if not isinstance(retain_last, int):
        raise TypeError("retain_last must be an integer.")

    if retain_last < 1:
        raise ValueError("retain_last must be at least 1.")

    selected_tables = (
        list(CURATED_TABLES)
        if table_names is None
        else list(table_names)
    )

    unknown_tables = sorted(
        set(selected_tables) - set(CURATED_TABLES)
    )

    if unknown_tables:
        raise ValueError(
            f"Unknown curated tables requested: {unknown_tables}"
        )

    if len(selected_tables) != len(set(selected_tables)):
        raise ValueError(
            "The table list contains duplicate table names."
        )

    if not selected_tables:
        raise ValueError("No tables were selected for maintenance.")

    return selected_tables


def check_tables_exist(spark, table_names):
    """Confirm that every selected Iceberg table exists."""

    missing_tables = [
        table_name
        for table_name in table_names
        if not spark.catalog.tableExists(table_name)
    ]

    if missing_tables:
        raise ValueError(
            "The following curated tables do not exist: "
            f"{missing_tables}. Run the build stages first."
        )


def compact_table(spark, table_name):
    """
    Combine small data files using Iceberg's bin-pack strategy.

    This rewrites data files without changing the logical table data.
    """

    # Iceberg procedure arguments use the namespace.table name.
    procedure_table = table_name.removeprefix("lake.")

    sql = f"""
        CALL lake.system.rewrite_data_files(
            table => '{procedure_table}',
            strategy => 'binpack'
        )
    """

    return spark.sql(sql).collect()


def expire_table_snapshots(
    spark,
    table_name,
    snapshot_retention_days,
    retain_last,
):
    """
    Expire snapshots older than the retention period.

    At least retain_last recent snapshots are preserved.
    """

    procedure_table = table_name.removeprefix("lake.")

    sql = f"""
        CALL lake.system.expire_snapshots(
            table => '{procedure_table}',
            older_than => (
                current_timestamp() -
                INTERVAL {snapshot_retention_days} DAYS
            ),
            retain_last => {retain_last}
        )
    """

    return spark.sql(sql).collect()


def run(
    spark,
    dry_run=False,
    snapshot_retention_days=7,
    retain_last=5,
    table_names=None,
):
    """
    Maintain selected curated Iceberg tables.

    Operations:
      1. Check that the selected tables exist.
      2. Compact selected analytical tables.
      3. Expire snapshots beyond the retention period.

    Set dry_run=True to inspect the maintenance plan without
    executing the Iceberg procedures.
    """

    started_at = time.perf_counter()

    logger = get_logger(
        "06_maintain_iceberg_tables",
        LOG_DIR / "06_maintain_iceberg_tables.log",
    )

    selected_tables = validate_options(
        snapshot_retention_days,
        retain_last,
        table_names,
    )

    logger.info("Starting Iceberg maintenance.")
    logger.info("Dry run: %s", dry_run)
    logger.info(
        "Snapshot retention: %s days.",
        snapshot_retention_days,
    )
    logger.info("Snapshots to retain: %s.", retain_last)

    # Do not start maintenance if the expected tables are missing.
    check_tables_exist(spark, selected_tables)

    compact_tables = [
        table_name
        for table_name in selected_tables
        if table_name in TABLES_TO_COMPACT
    ]

    results = {
        "compaction": [],
        "snapshot_expiration": [],
    }

    if dry_run:
        logger.info("DRY RUN: no maintenance operations will execute.")

        for table_name in compact_tables:
            logger.info(
                "Would compact data files in %s.",
                table_name,
            )
            results["compaction"].append({
                "table": table_name,
                "status": "planned",
            })

        for table_name in selected_tables:
            logger.info(
                "Would expire old snapshots in %s.",
                table_name,
            )
            results["snapshot_expiration"].append({
                "table": table_name,
                "status": "planned",
            })

    else:
        # Compact the larger analytical tables first.
        for table_name in compact_tables:
            operation_started = time.perf_counter()

            logger.info(
                "Compacting data files in %s.",
                table_name,
            )

            procedure_result = compact_table(
                spark,
                table_name,
            )

            elapsed_seconds = (
                time.perf_counter() - operation_started
            )

            logger.info(
                "Compaction completed for %s in %.2f seconds.",
                table_name,
                elapsed_seconds,
            )

            results["compaction"].append({
                "table": table_name,
                "status": "completed",
                "elapsed_seconds": round(elapsed_seconds, 2),
                "procedure_result": procedure_result,
            })

        # Expire old snapshots after compaction.
        for table_name in selected_tables:
            operation_started = time.perf_counter()

            logger.info(
                "Expiring old snapshots in %s.",
                table_name,
            )

            procedure_result = expire_table_snapshots(
                spark,
                table_name,
                snapshot_retention_days,
                retain_last,
            )

            elapsed_seconds = (
                time.perf_counter() - operation_started
            )

            logger.info(
                "Snapshot expiration completed for %s "
                "in %.2f seconds.",
                table_name,
                elapsed_seconds,
            )

            results["snapshot_expiration"].append({
                "table": table_name,
                "status": "completed",
                "elapsed_seconds": round(elapsed_seconds, 2),
                "procedure_result": procedure_result,
            })

    total_seconds = time.perf_counter() - started_at

    results["dry_run"] = dry_run
    results["total_elapsed_seconds"] = round(total_seconds, 2)

    logger.info(
        "Iceberg maintenance finished in %.2f seconds.",
        total_seconds,
    )

    return results


if __name__ == "__main__":
    raise SystemExit(
        "This job requires an existing SparkSession. "
        "Import it and call run(spark) from the project runner."
    )
