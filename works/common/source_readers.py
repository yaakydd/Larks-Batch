"""Shared readers for the Kloud Kart source exports."""

from pathlib import Path

from common.config import DATA_DIR
from common.schemas import (
    LEGACY_CLICKSTREAM_SCHEMA,
    PLATFORM_CLICKSTREAM_SCHEMA,
    LEGACY_ORDERS_SCHEMA,
    PLATFORM_ORDERS_SCHEMA,
    PRODUCTS_SCHEMA,
    PROMOTIONS_SCHEMA,
    FINANCE_CORRECTIONS_SCHEMA,
)


def find_parquet_files(folder, pattern):
    """Find Parquet files matching a source partition pattern."""
    files = sorted(Path(folder).glob(pattern))

    if not files:
        raise FileNotFoundError(
            f"No Parquet files found in {folder} matching {pattern}"
        )

    return files


def read_clickstream(spark, source_type, data_root=DATA_DIR):
    """Read one clickstream format using its explicit schema."""
    data_root = Path(data_root)
    source_root = data_root / "clickstream"

    if source_type == "legacy":
        pattern = "year=*/month=*/*.parquet"
        schema = LEGACY_CLICKSTREAM_SCHEMA

    elif source_type == "platform":
        pattern = "ingest_date=*/*.parquet"
        schema = PLATFORM_CLICKSTREAM_SCHEMA

    else:
        raise ValueError(
            f"Unknown clickstream source type: {source_type}"
        )

    files = find_parquet_files(source_root, pattern)

    return (
        spark.read
        .schema(schema)
        .option("basePath", str(source_root))
        .parquet(*[str(file) for file in files])
    )


def classify_order_file(spark, file_path):
    """Identify an order export using its stored Parquet schema."""
    actual_schema = spark.read.parquet(str(file_path)).schema

    actual = {
        field.name: field.dataType.simpleString()
        for field in actual_schema.fields
    }

    expected_schemas = {
        "legacy": LEGACY_ORDERS_SCHEMA,
        "platform": PLATFORM_ORDERS_SCHEMA,
    }

    for source_type, schema in expected_schemas.items():
        expected = {
            field.name: field.dataType.simpleString()
            for field in schema.fields
        }

        if all(
            actual.get(name) == data_type
            for name, data_type in expected.items()
        ):
            return source_type

    raise ValueError(
        f"Unrecognised order schema in {file_path}. "
        f"Actual fields and types: {actual}"
    )


def read_orders(spark, data_root=DATA_DIR):
    """Read legacy and platform orders separately."""
    data_root = Path(data_root)
    orders_root = data_root / "orders"

    files = find_parquet_files(
        orders_root,
        "export_date=*/*.parquet",
    )

    grouped_files = {
        "legacy": [],
        "platform": [],
    }

    # Identify each file by its actual schema, not its export date.
    for file_path in files:
        source_type = classify_order_file(spark, file_path)
        grouped_files[source_type].append(str(file_path))

    schemas = {
        "legacy": LEGACY_ORDERS_SCHEMA,
        "platform": PLATFORM_ORDERS_SCHEMA,
    }

    orders = {}

    for source_type, file_paths in grouped_files.items():
        if file_paths:
            orders[f"{source_type}_orders"] = (
                spark.read
                .schema(schemas[source_type])
                .option("basePath", str(orders_root))
                .parquet(*file_paths)
            )

    if not orders:
        raise ValueError("No recognised order exports were found.")

    return orders


def read_reference_data(spark, data_root=DATA_DIR):
    """Read products, promotions and Finance corrections."""
    data_root = Path(data_root)
    reference_root = data_root / "reference"

    products_path = reference_root / "products.parquet"
    promotions_path = reference_root / "promotions.csv"
    corrections_path = (
        data_root / "corrections" / "finance_corrections.csv"
    )

    for file_path in (
        products_path,
        promotions_path,
        corrections_path,
    ):
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Required source file not found: {file_path}"
            )

    products = (
        spark.read
        .schema(PRODUCTS_SCHEMA)
        .parquet(str(products_path))
    )

    promotions = (
        spark.read
        .schema(PROMOTIONS_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(promotions_path))
    )

    corrections = (
        spark.read
        .schema(FINANCE_CORRECTIONS_SCHEMA)
        .option("header", True)
        .option("mode", "FAILFAST")
        .csv(str(corrections_path))
    )

    return {
        "products": products,
        "promotions": promotions,
        "finance_corrections": corrections,
    }


def read_all_sources(spark, data_root=DATA_DIR):
    """Read all supplied datasets and return them by dataset name."""
    data_root = Path(data_root)

    datasets = {
        "legacy_clickstream": read_clickstream(
            spark, "legacy", data_root
        ),
        "platform_clickstream": read_clickstream(
            spark, "platform", data_root
        ),
    }

    datasets.update(read_orders(spark, data_root))
    datasets.update(read_reference_data(spark, data_root))

    return datasets
