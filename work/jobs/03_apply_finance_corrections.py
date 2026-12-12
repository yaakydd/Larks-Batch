"""Apply valid Finance corrections and retain an audit of their outcomes."""

from pyspark.sql import functions as F

from common.config import LOG_DIR
from common.run_logging import get_logger


def build_correction_summary(corrections):
    """Group corrections by order line and identify conflicting versions."""

    return (
        corrections
        .groupBy("order_id", "line_no")
        .agg(
            F.count("*").alias("correction_count"),
            F.countDistinct(
                F.struct(
                    "correct_discount_ghs",
                    "reason",
                    "raised_on",
                )
            ).alias("distinct_versions"),
            F.first("correct_discount_ghs").alias(
                "correct_discount_ghs"
            ),
            F.first("reason").alias("reason"),
            F.first("raised_on").alias("raised_on"),
        )
    )


def build_correction_audit(orders, summary):
    """Record one audit outcome for each distinct correction key."""

    order_keys = (
        orders
        .select("order_id", "line_no")
        .dropDuplicates()
        .withColumn("order_line_found", F.lit(True))
    )

    audit = summary.join(
        order_keys,
        on=["order_id", "line_no"],
        how="left",
    )

    status = (
        F.when(
            F.col("order_id").isNull() | F.col("line_no").isNull(),
            "invalid_key",
        )
        .when(
            F.col("distinct_versions") > 1,
            "conflicting_duplicate",
        )
        .when(
            F.col("correct_discount_ghs").isNull()
            | F.col("reason").isNull()
            | (F.trim(F.col("reason")) == ""),
            "invalid_correction",
        )
        .when(
            F.col("order_line_found").isNull(),
            "unmatched_order_line",
        )
        .when(
            F.col("correction_count") > 1,
            "identical_duplicates_collapsed",
        )
        .otherwise("applied")
    )

    return audit.select(
        "order_id",
        "line_no",
        "correction_count",
        "distinct_versions",
        "correct_discount_ghs",
        "reason",
        "raised_on",
        status.alias("correction_status"),
    )


def build_corrected_order_lines(orders, summary):
    """Apply valid, unambiguous corrections without duplicate column names."""

    valid_corrections = (
        summary
        .filter(
            F.col("order_id").isNotNull()
            & F.col("line_no").isNotNull()
            & (F.col("distinct_versions") == 1)
            & F.col("correct_discount_ghs").isNotNull()
            & F.col("reason").isNotNull()
            & (F.trim(F.col("reason")) != "")
        )
        .select(
            "order_id",
            "line_no",
            "correct_discount_ghs",
            "reason",
        )
    )

    joined = orders.alias("o").join(
        valid_corrections.alias("c"),
        on=["order_id", "line_no"],
        how="left",
    )

    output_columns = []

    for column_name in orders.columns:
        if column_name == "discount_ghs":
            output_columns.extend([
                F.col("o.discount_ghs").alias(
                    "original_discount_ghs"
                ),
                F.coalesce(
                    F.col("c.correct_discount_ghs"),
                    F.col("o.discount_ghs"),
                ).alias("discount_ghs"),
            ])
        else:
            output_columns.append(
                F.col(f"o.{column_name}").alias(column_name)
            )

    output_columns.extend([
        F.col("c.reason").alias("correction_reason"),
        F.col("c.correct_discount_ghs")
        .isNotNull()
        .alias("correction_applied"),
    ])

    return joined.select(*output_columns)


def run(spark):
    """Apply Finance corrections to the curated order lines."""

    logger = get_logger(
        "03_apply_finance_corrections",
        LOG_DIR / "03_apply_finance_corrections.log",
    )

    logger.info("Starting Finance correction process.")

    orders = spark.table("lake.curated.order_lines")
    corrections = spark.table("lake.curated.finance_corrections")

    summary = build_correction_summary(corrections)

    audit = build_correction_audit(
        orders,
        summary,
    )

    corrected_orders = build_corrected_order_lines(
        orders,
        summary,
    )

    (
        corrected_orders.writeTo(
            "lake.curated.order_lines_corrected"
        )
        .using("iceberg")
        .partitionedBy("order_month")
        .createOrReplace()
    )

    (
        audit.writeTo(
            "lake.curated.finance_correction_audit"
        )
        .using("iceberg")
        .createOrReplace()
    )

    logger.info("Finance correction process completed.")

    return {
        "order_lines_corrected": corrected_orders,
        "finance_correction_audit": audit,
    }