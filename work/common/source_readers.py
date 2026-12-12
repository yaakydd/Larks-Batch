
"""Shared readers for the Kloud Kart source exports."""

from pathlib import Path

from pyspark.sql import functions as F

from common.config import DATA_DIR
from common.export_contract import (
    schema_signature,
    assert_schema_compatible,
    validate_csv_header,
)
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
    files = sorted(
        path
        for path in Path(folder).glob(pattern)
        if path.is_file()
    )

    if not files:
        raise FileNotFoundError(
            f"No Parquet files found in {folder} matching {pattern}"
        )

    return files


def validate_parquet_schema(
    spark,
    file_path,
    expected_schema,
    dataset_name,
):
    """Check a Parquet file's physical schema against its contract."""
    try:
        actual_schema = spark.read.parquet(str(file_path)).schema
    except Exception as error:
        raise ValueError(
            f"Cannot read schema for {file_path}: {error}"
        ) from error

    assert_schema_compatible(
        schema_signature(expected_schema),
        schema_signature(actual_schema),
        f"{dataset_name}: {file_path}",
    )


def add_source_file(dataframe):
    """Add the original file path to each source record."""
    return dataframe.withColumn(
        "source_file",
        F.input_file_name(),
    )


def read_clickstream(spark, source_type, data_root=DATA_DIR):
    """Validate and read one clickstream format with its explicit schema."""
    data_root = Path(data_root)
    source_root = data_root / "clickstream"

    contracts = {
        "legacy": (
            "year=*/month=*/*.parquet",
            LEGACY_CLICKSTREAM_SCHEMA,
        ),
        "platform": (
            "ingest_date=*/*.parquet",
            PLATFORM_CLICKSTREAM_SCHEMA,
        ),
    }

    if source_type not in contracts:
        raise ValueError(
            f"Unknown clickstream source type: {source_type}"
        )

    pattern, schema = contracts[source_type]
    files = find_parquet_files(source_root, pattern)

    for file_path in files:
        validate_parquet_schema(
            spark,
            file_path,
            schema,
            f"{source_type} clickstream",
        )

    dataframe = (
        spark.read
        .schema(schema)
        .option("basePath", str(source_root))
        .parquet(*[str(path) for path in files])
    )

    return add_source_file(dataframe)


def classify_order_file(spark, file_path):
    """Identify an order file using its physical Parquet schema."""
    expected_schemas = {
        "legacy": LEGACY_ORDERS_SCHEMA,
        "platform": PLATFORM_ORDERS_SCHEMA,
    }

    try:
        actual_schema = spark.read.parquet(str(file_path)).schema
    except Exception as error:
        raise ValueError(
            f"Cannot read order schema from {file_path}: {error}"
        ) from error

    actual_signature = schema_signature(actual_schema)

    for source_type, expected_schema in expected_schemas.items():
        try:
            assert_schema_compatible(
                schema_signature(expected_schema),
                actual_signature,
                f"{source_type} orders",
            )
            return source_type
        except ValueError:
            continue

    raise ValueError(
        f"Unrecognised order schema in {file_path}. "
        f"Found: {actual_signature}"
    )


def read_orders(spark, data_root=DATA_DIR):
    """Classify, validate and read legacy and platform order exports."""
    data_root = Path(data_root)
    orders_root = data_root / "orders"

    files = find_parquet_files(
        orders_root,
        "export_date=*/*.parquet",
    )

    schemas = {
        "legacy": LEGACY_ORDERS_SCHEMA,
        "platform": PLATFORM_ORDERS_SCHEMA,
    }

    grouped_files = {
        "legacy": [],
        "platform": [],
    }

    for file_path in files:
        source_type = classify_order_file(spark, file_path)
        grouped_files[source_type].append(str(file_path))

    datasets = {}

    for source_type, file_paths in grouped_files.items():
        if not file_paths:
            continue

        dataframe = (
            spark.read
            .schema(schemas[source_type])
            .option("basePath", str(orders_root))
            .parquet(*file_paths)
        )

        datasets[f"{source_type}_orders"] = add_source_file(dataframe)

    return datasets


def read_reference_data(spark, data_root=DATA_DIR):
    """Validate and read products, promotions and Finance corrections."""
    data_root = Path(data_root)

    products_path = data_root / "reference" / "products.parquet"
    promotions_path = data_root / "reference" / "promotions.csv"
    corrections_path = (
        data_root / "corrections" / "finance_corrections.csv"
    )

    required_files = (
        products_path,
        promotions_path,
        corrections_path,
    )

    for file_path in required_files:
        if not file_path.is_file():
            raise FileNotFoundError(
                f"Required source file not found: {file_path}"
            )

    validate_parquet_schema(
        spark,
        products_path,
        PRODUCTS_SCHEMA,
        "products",
    )

    validate_csv_header(promotions_path, PROMOTIONS_SCHEMA)
    validate_csv_header(corrections_path, FINANCE_CORRECTIONS_SCHEMA)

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
        "products": add_source_file(products),
        "promotions": add_source_file(promotions),
        "finance_corrections": add_source_file(corrections),
    }


def read_all_sources(spark, data_root=DATA_DIR):
    """Read all source datasets and return them by dataset name."""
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
