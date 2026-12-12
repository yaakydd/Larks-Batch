"""Explicit schemas for the supplied Kloud Kart source exports."""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    DecimalType,
    TimestampType,
    DateType,
)


# Legacy clickstream: prices are in Ghana cedis.
LEGACY_CLICKSTREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("price_ghs", DoubleType(), True),
    StructField("device", StringType(), True),
    StructField("city", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("order_id", StringType(), True),
])

# Platform clickstream: prices are in pesewas.
PLATFORM_CLICKSTREAM_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("price_pesewas", LongType(), True),
    StructField("device", StringType(), True),
    StructField("city", StringType(), True),
    StructField("referrer", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("app_version", StringType(), True),
])


def order_schema(customer_id_type):
    """Create an order schema with the source-specific customer ID type."""
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("line_no", IntegerType(), True),
        StructField("customer_id", customer_id_type, True),
        StructField("product_id", IntegerType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price_ghs", DecimalType(12, 2), True),
        StructField("discount_ghs", DecimalType(12, 2), True),
        StructField("promo_code", StringType(), True),
        StructField("order_ts", TimestampType(), True),
        StructField("channel", StringType(), True),
        StructField("city", StringType(), True),
        StructField("status", StringType(), True),
        StructField("exported_at", TimestampType(), True),
    ])


# The customer ID changes from numeric to C-prefixed text.
LEGACY_ORDERS_SCHEMA = order_schema(LongType())
PLATFORM_ORDERS_SCHEMA = order_schema(StringType())


PRODUCTS_SCHEMA = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("subcategory", StringType(), True),
    StructField("brand", StringType(), True),
    StructField("list_price_ghs", DecimalType(12, 2), True),
    StructField("launched_on", DateType(), True),
])


PROMOTIONS_SCHEMA = StructType([
    StructField("promo_code", StringType(), True),
    StructField("promo_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("hero_product_id", IntegerType(), True),
    StructField("discount_pct", IntegerType(), True),
    StructField("starts_at_local", StringType(), True),
    StructField("ends_at_local", StringType(), True),
])


FINANCE_CORRECTIONS_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("line_no", IntegerType(), True),
    StructField("correct_discount_ghs", DecimalType(12, 2), True),
    StructField("reason", StringType(), True),
    StructField("raised_on", StringType(), True),
])
