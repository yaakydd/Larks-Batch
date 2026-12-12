"""Calculate promotion performance using actual promotion time windows."""

from pyspark.sql import functions as F

from common.config import LOG_DIR
from common.run_logging import get_logger


def prepare_promotions(promotions):
    """Convert the promotion start and end values into timestamps."""

    return (
        promotions
        .withColumn(
            "promotion_start_ts",
            F.to_timestamp("starts_at_local", "yyyy-MM-dd HH:mm"),
        )
        .withColumn(
            "promotion_end_ts",
            F.to_timestamp("ends_at_local", "yyyy-MM-dd HH:mm"),
        )
    )


def validate_promotions(promotions):
    """Fail when promotion keys or time windows are invalid."""

    duplicate_codes = (
        promotions
        .groupBy("promo_code")
        .count()
        .filter(
            F.col("promo_code").isNull()
            | (F.col("count") > 1)
        )
    )

    if duplicate_codes.limit(1).count() > 0:
        raise ValueError(
            "Promotion codes must be non-null and unique."
        )

    invalid_windows = promotions.filter(
        F.col("promotion_start_ts").isNull()
        | F.col("promotion_end_ts").isNull()
        | (
            F.col("promotion_start_ts")
            > F.col("promotion_end_ts")
        )
    )

    if invalid_windows.limit(1).count() > 0:
        raise ValueError(
            "One or more promotion time windows are invalid."
        )


def build_promotion_calendar(promotions):
    """Create a row for each date covered by a promotion."""

    return (
        promotions
        .withColumn(
            "promotion_date",
            F.explode(
                F.sequence(
                    F.to_date("promotion_start_ts"),
                    F.to_date("promotion_end_ts"),
                    F.expr("interval 1 day"),
                )
            ),
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("promotion_date"),
        )
        .select(
            "promo_code",
            "promo_name",
            "category",
            "promotion_date",
            "day_of_week",
        )
    )


def build_promotion_daily_sales(orders, promotions):
    """Include order lines only when timestamps fall in a promotion window."""

    order_data = orders.withColumn(
        "order_date",
        F.to_date("order_ts"),
    ).alias("o")

    promotion_data = promotions.alias("p")

    matched_orders = order_data.join(
        promotion_data,
        on=(
            (F.col("o.promo_code") == F.col("p.promo_code"))
            & (F.col("o.order_ts") >= F.col("p.promotion_start_ts"))
            & (F.col("o.order_ts") <= F.col("p.promotion_end_ts"))
        ),
        how="inner",
    )

    return (
        matched_orders
        .groupBy(
            F.col("p.promo_code").alias("promo_code"),
            F.col("o.order_date").alias("promotion_date"),
        )
        .agg(
            F.countDistinct("o.order_id").alias("orders"),
            F.sum("o.quantity").alias("units"),
            F.sum(
                F.col("o.quantity") * F.col("o.unit_price_ghs")
            ).alias("gross_sales_ghs"),
            F.sum("o.discount_ghs").alias("discounts_ghs"),
        )
        .withColumn(
            "net_sales_ghs",
            F.col("gross_sales_ghs") - F.col("discounts_ghs"),
        )
    )


def build_ordinary_day_baseline(orders, products, promotion_calendar):
    """Calculate observed ordinary daily sales by category and weekday."""

    promotion_dates = (
        promotion_calendar
        .select("promotion_date")
        .distinct()
    )

    order_data = (
        orders
        .withColumn("order_date", F.to_date("order_ts"))
        .join(
            products.select("product_id", "category"),
            on="product_id",
            how="left",
        )
    )

    ordinary_orders = order_data.join(
        promotion_dates,
        order_data["order_date"] == promotion_dates["promotion_date"],
        how="left_anti",
    )

    daily_sales = (
        ordinary_orders
        .groupBy("category", "order_date")
        .agg(
            F.sum(
                F.col("quantity") * F.col("unit_price_ghs")
            ).alias("gross_sales_ghs"),
            F.sum("discount_ghs").alias("discounts_ghs"),
        )
        .withColumn(
            "net_sales_ghs",
            F.col("gross_sales_ghs") - F.col("discounts_ghs"),
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("order_date"),
        )
    )

    # This baseline averages observed category-days with order activity.
    # It does not synthesize zero-sales days because the supplied source
    # does not establish whether every no-order date was an operating day.
    return (
        daily_sales
        .groupBy("category", "day_of_week")
        .agg(
            F.avg("net_sales_ghs").alias(
                "baseline_net_sales_ghs"
            ),
            F.count("*").alias("baseline_day_count"),
        )
    )


def build_promotion_comparison(promotion_daily, baseline):
    """Compare average promotion sales with ordinary-day averages."""

    promotion_summary = (
        promotion_daily
        .groupBy(
            "promo_code",
            "promo_name",
            "category",
            "day_of_week",
        )
        .agg(
            F.avg("net_sales_ghs").alias(
                "average_promotion_net_sales_ghs"
            ),
            F.count("*").alias("promotion_day_count"),
        )
    )

    comparison = promotion_summary.join(
        baseline,
        on=["category", "day_of_week"],
        how="left",
    )

    return comparison.withColumn(
        "net_sales_lift_pct",
        F.when(
            F.col("baseline_net_sales_ghs") > 0,
            (
                (
                    F.col("average_promotion_net_sales_ghs")
                    - F.col("baseline_net_sales_ghs")
                )
                / F.col("baseline_net_sales_ghs")
            ) * 100,
        ),
    )


def run(spark):
    """Build and save the promotion performance tables."""

    logger = get_logger(
        "04_build_promotion_performance",
        LOG_DIR / "04_build_promotion_performance.log",
    )

    logger.info("Starting promotion performance calculation.")

    orders = spark.table("lake.curated.order_lines_corrected")
    promotions = prepare_promotions(
        spark.table("lake.curated.promotions")
    )
    products = spark.table("lake.curated.products")

    validate_promotions(promotions)

    calendar = build_promotion_calendar(promotions)

    # A promotion should have exactly one calendar row per covered date.
    duplicate_calendar_rows = (
        calendar
        .groupBy("promo_code", "promotion_date")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_calendar_rows.limit(1).count() > 0:
        raise ValueError(
            "Promotion calendar contains duplicate promotion dates."
        )

    daily_sales = build_promotion_daily_sales(
        orders,
        promotions,
    )

    promotion_daily = (
        calendar
        .join(
            daily_sales,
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

    baseline = build_ordinary_day_baseline(
        orders,
        products,
        calendar,
    )

    comparison = build_promotion_comparison(
        promotion_daily,
        baseline,
    )

    (
        promotion_daily.writeTo(
            "lake.curated.promotion_daily_performance"
        )
        .using("iceberg")
        .partitionedBy("promotion_month")
        .createOrReplace()
    )

    (
        comparison.writeTo(
            "lake.curated.promotion_comparison"
        )
        .using("iceberg")
        .createOrReplace()
    )

    logger.info("Promotion performance calculation completed.")

    return {
        "promotion_daily_performance": promotion_daily,
        "promotion_comparison": comparison,
    }