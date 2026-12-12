"""Apply valid Finance corrections to curated order lines."""

from pyspark.sql import functions as F

from common.config import LOG_DIR
from common.run_logging import get_logger


def build_correction_summary(corrections):
    """Summarise corrections by order line and identify duplicates."""

    return (
        corrections
        .groupBy("order_id", "line_no")
        .agg(
            F.count("*").alias("correction_row_count"),
            F.countDistinct(
                F.struct(
                    "correct_discount_ghs",
                    "reason",
                    "raised_on",
                )
            ).alias("correction_versions"),
            F.first("correct_discount_ghs").alias(
                "correct_discount_ghs"
            ),
            F.first("reason").alias("reason"),
            F.first("raised_on").alias("raised_on"),
        )
    )


def build_correction_audit(summary, order_lines):
    """Classify correction keys without applying any changes."""

    order_keys = (
        order_lines
        .select("order_id", "line_no")
        .dropDuplicates()
    )

    audit = summary.join(
        order_keys.withColumn("order_exists", F.lit(True)),
        on=["order_id", "line_no"],
        how="left",
    )

    return audit.withColumn(
        "correction_status",
        F.when(
            F.col("order_id").isNull()
            | F.col("line_no").isNull(),
            "invalid_key",
        )
        .when(
            F.col("correction_versions") > 1,
            "conflicting_duplicate",
        )
        .when(
            F.col("correct_discount_ghs").isNull()
            | F.col("reason").isNull()
            | (F.trim(F.col("reason")) == ""),
            "invalid_correction",
        )
        .when(
            F.col("order_exists").isNull(),
            "unmatched_order_line",
        )
        .when(
            F.col("correction_row_count") > 1,
            "identical_duplicates_collapsed",
        )
        .otherwise("applied")
    ).drop("order_exists")


def build_corrected_order_lines(order_lines, audit):
    """Apply only valid, unambiguous corrections to matching order lines."""

    valid_corrections = (
        audit
        .filter(
            F.col("correction_status").isin(
                "applied",
                "identical_duplicates_collapsed",
            )
        )
        .select(
            "order_id",
            "line_no",
            "correct_discount_ghs",
            "reason",
        )
    )

    joined = order_lines.alias("orders").join(
        valid_corrections.alias("corrections"),
        on=["order_id", "line_no"],
        how="left",
    )

    # Keep all original order columns and preserve the original discount.
    selected_columns = []

    for column in order_lines.columns:
        if column == "discount_ghs":
            selected_columns.append(
                F.col("orders.discount_ghs").alias(
                    "original_discount_ghs"
                )
            )

            selected_columns.append(
                F.coalesce(
                    F.col("corrections.correct_discount_ghs"),
                    F.col("orders.discount_ghs"),
                ).alias("discount_ghs")
            )
        else:
            selected_columns.append(
                F.col(f"orders.{column}").alias(column)
            )

    selected_columns.extend([
        F.col("corrections.reason").alias(
            "finance_correction_reason"
        ),
        F.col("corrections.correct_discount_ghs")
        .isNotNull()
        .alias("correction_applied"),
    ])

    return joined.select(*selected_columns)


def run(spark):
    """Build corrected order lines and a Finance correction audit."""

    logger = get_logger(
        "stage_03_finance",
        LOG_DIR / "03_apply_finance_corrections.log",
    )

    logger.info("Starting Finance correction processing.")

    order_lines = spark.table("lake.curated.order_lines")
    corrections = spark.table(
        "lake.curated.finance_corrections"
    )

    summary = build_correction_summary(corrections)

    audit = build_correction_audit(
        summary,
        order_lines,
    )

    corrected_orders = build_corrected_order_lines(
        order_lines,
        audit,
    )

    # Preserve the original curated order_lines table.
    corrected_orders.writeTo(
        "lake.curated.order_lines_corrected"
    ).using("iceberg").createOrReplace()

    audit.writeTo(
        "lake.curated.finance_correction_audit"
    ).using("iceberg").createOrReplace()

    logger.info(
        "Finance correction processing completed."
    )

    return {
        "tables": [
            "lake.curated.order_lines_corrected",
            "lake.curated.finance_correction_audit",
        ],
        "status": "prepared_for_verification",
    }
