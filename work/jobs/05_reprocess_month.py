"""Reprocess one business month and replace its affected Iceberg data."""

from datetime import datetime
from pathlib import Path
import re
import runpy
import time

from pyspark.sql import functions as F

from common.config import DATA_DIR, LOG_DIR
from common.source_readers import read_all_sources
from common.run_logging import get_logger


def load_stage_functions():
    """Reuse preparation and business logic from the earlier stages."""

    jobs_dir = Path(__file__).resolve().parent

    stage_02 = runpy.run_path(
        str(jobs_dir / "02_build_curated_tables.py")
    )
    stage_03 = runpy.run_path(
        str(jobs_dir / "03_apply_finance_corrections.py")
    )
    stage_04 = runpy.run_path(
        str(jobs_dir / "04_build_promotion_performance.py")
    )

    return {
        "prepare_clickstream": stage_02["prepare_clickstream"],
        "prepare_orders": stage_02["prepare_orders"],
        "build_correction_summary": stage_03[
            "build_correction_summary"
        ],
        "build_correction_audit": stage_03[
            "build_correction_audit"
        ],
        "build_corrected_order_lines": stage_03[
            "build_corrected_order_lines"
        ],
        "prepare_promotions": stage_04["prepare_promotions"],
        "validate_promotions": stage_04["validate_promotions"],
        "build_promotion_calendar": stage_04[
            "build_promotion_calendar"
        ],
        "build_promotion_daily_sales": stage_04[
            "build_promotion_daily_sales"
        ],
        "build_ordinary_day_baseline": stage_04[
            "build_ordinary_day_baseline"
        ],
        "build_promotion_comparison": stage_04[
            "build_promotion_comparison"
        ],
    }


def get_month_start(month):
    """Validate an exact YYYY-MM value and return its first day."""

    if not isinstance(month, str) or not re.fullmatch(
        r"\d{4}-(0[1-9]|1[0-2])",
        month,
    ):
        raise ValueError(
            "Month must use YYYY-MM format, for example 2026-02."
        )

    try:
        return datetime.strptime(month, "%Y-%m").date()
    except ValueError as error:
        raise ValueError(
            "Month must be a valid calendar month in YYYY-MM format."
        ) from error


def overwrite_month(df, table_name, partition_column, month_start):
    """Replace one Iceberg partition, including when the result is empty."""

    condition = F.col(partition_column) == F.lit(month_start)

    df.writeTo(table_name).overwrite(condition)


def combine_clickstream_sources(sources, prepare_clickstream):
    """Prepare and combine the legacy and platform clickstream records."""

    frames = []

    for source_type in ("legacy", "platform"):
        source_name = f"{source_type}_clickstream"
        source_df = sources.get(source_name)

        if source_df is not None:
            frames.append(
                prepare_clickstream(source_df, source_type)
            )

    if not frames:
        raise ValueError("No clickstream source datasets were found.")

    combined = frames[0]

    for frame in frames[1:]:
        combined = combined.unionByName(frame)

    return combined


def combine_order_sources(sources, prepare_orders):
    """Prepare and combine the available order sources."""

    frames = []

    for source_type in ("legacy", "platform"):
        source_name = f"{source_type}_orders"
        source_df = sources.get(source_name)

        if source_df is not None:
            frames.append(
                prepare_orders(source_df, source_type)
            )

    if not frames:
        raise ValueError("No order source datasets were found.")

    combined = frames[0]

    for frame in frames[1:]:
        combined = combined.unionByName(frame)

    return combined


def build_monthly_promotion_daily(
    corrected_month,
    promotions,
    calendar,
    month_start,
    functions,
):
    """Recalculate promotion daily results for the requested month."""

    month_end = F.add_months(
        F.lit(month_start).cast("date"),
        1,
    )

    calendar_month = calendar.filter(
        (F.col("promotion_date") >= F.lit(month_start))
        & (F.col("promotion_date") < month_end)
    )

    daily_sales = functions["build_promotion_daily_sales"](
        corrected_month,
        promotions,
    )

    daily_sales_month = daily_sales.filter(
        (F.col("promotion_date") >= F.lit(month_start))
        & (F.col("promotion_date") < month_end)
    )

    return (
        calendar_month
        .join(
            daily_sales_month,
            on=["promo_code", "promotion_date"],
            how="left",
        )
        .withColumn("orders", F.coalesce(F.col("orders"), F.lit(0)))
        .withColumn("units", F.coalesce(F.col("units"), F.lit(0)))
        .withColumn(
            "gross_sales_ghs",
            F.coalesce(
                F.col("gross_sales_ghs"),
                F.lit(0).cast("decimal(20,2)"),
            ),
        )
        .withColumn(
            "discounts_ghs",
            F.coalesce(
                F.col("discounts_ghs"),
                F.lit(0).cast("decimal(20,2)"),
            ),
        )
        .withColumn(
            "net_sales_ghs",
            F.col("gross_sales_ghs") - F.col("discounts_ghs"),
        )
        .withColumn(
            "promotion_month",
            F.trunc("promotion_date", "month"),
        )
    )


def run(spark, month, data_root=DATA_DIR):
    """Reprocess one month across the affected curated tables."""

    started_at = time.perf_counter()
    month_start = get_month_start(month)
    data_root = Path(data_root)

    if not data_root.exists():
        raise FileNotFoundError(
            f"Source data directory does not exist: {data_root}"
        )

    logger = get_logger(
        "05_reprocess_month",
        LOG_DIR / "05_reprocess_month.log",
    )

    logger.info("Starting reprocessing for %s.", month)

    try:
        functions = load_stage_functions()

        # Read every source partition so late arrivals and re-exported
        # historical orders are not missed by filtering on export dates.
        sources = read_all_sources(spark, data_root)

        clickstream = combine_clickstream_sources(
            sources,
            functions["prepare_clickstream"],
        )

        clickstream_month = clickstream.filter(
            F.col("event_month") == F.lit(month_start)
        )

        overwrite_month(
            clickstream_month,
            "lake.curated.clickstream_events",
            "event_month",
            month_start,
        )
        logger.info("Replaced clickstream month %s.", month)

        orders = combine_order_sources(
            sources,
            functions["prepare_orders"],
        )

        orders_month = orders.filter(
            F.col("order_month") == F.lit(month_start)
        )

        overwrite_month(
            orders_month,
            "lake.curated.order_lines",
            "order_month",
            month_start,
        )
        logger.info("Replaced order month %s.", month)

        corrections = sources["finance_corrections"]

        (
            corrections.writeTo(
                "lake.curated.finance_corrections"
            )
            .using("iceberg")
            .createOrReplace()
        )

        correction_summary = functions[
            "build_correction_summary"
        ](corrections)

        corrected_month = functions[
            "build_corrected_order_lines"
        ](
            orders_month,
            correction_summary,
        )

        overwrite_month(
            corrected_month,
            "lake.curated.order_lines_corrected",
            "order_month",
            month_start,
        )
        logger.info("Replaced corrected order month %s.", month)

        all_orders = spark.table("lake.curated.order_lines")

        correction_audit = functions[
            "build_correction_audit"
        ](
            all_orders,
            correction_summary,
        )

        (
            correction_audit.writeTo(
                "lake.curated.finance_correction_audit"
            )
            .using("iceberg")
            .createOrReplace()
        )
        logger.info("Refreshed Finance correction audit.")

        promotions = functions["prepare_promotions"](
            spark.table("lake.curated.promotions")
        )
        functions["validate_promotions"](promotions)

        calendar = functions["build_promotion_calendar"](
            promotions
        )

        promotion_daily = build_monthly_promotion_daily(
            corrected_month,
            promotions,
            calendar,
            month_start,
            functions,
        )

        overwrite_month(
            promotion_daily,
            "lake.curated.promotion_daily_performance",
            "promotion_month",
            month_start,
        )
        logger.info(
            "Replaced promotion daily results for %s.",
            month,
        )

        # The baseline is global, so the complete comparison is rebuilt.
        all_corrected_orders = spark.table(
            "lake.curated.order_lines_corrected"
        )
        products = spark.table("lake.curated.products")

        baseline = functions["build_ordinary_day_baseline"](
            all_corrected_orders,
            products,
            calendar,
        )

        promotion_comparison = functions[
            "build_promotion_comparison"
        ](
            spark.table("lake.curated.promotion_daily_performance"),
            baseline,
        )

        (
            promotion_comparison.writeTo(
                "lake.curated.promotion_comparison"
            )
            .using("iceberg")
            .createOrReplace()
        )

        elapsed_seconds = time.perf_counter() - started_at

        logger.info(
            "Reprocessing for %s completed in %.2f seconds.",
            month,
            elapsed_seconds,
        )

        return {
            "month": month,
            "elapsed_seconds": elapsed_seconds,
            "clickstream_events": clickstream_month,
            "order_lines": orders_month,
            "order_lines_corrected": corrected_month,
            "finance_correction_audit": correction_audit,
            "promotion_daily_performance": promotion_daily,
            "promotion_comparison": promotion_comparison,
        }

    except Exception:
        logger.exception(
            "Reprocessing for %s failed. Some earlier table writes may "
            "already have completed. Rerun the same month from the "
            "beginning before relying on downstream tables.",
            month,
        )
        raise