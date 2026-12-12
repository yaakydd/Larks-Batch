
"""Stage 1: Inspect distinct schemas in the raw Parquet sources."""

import sys
from collections import defaultdict
from pathlib import Path

from pyspark.sql import SparkSession


SOURCE_GROUPS = {
    "clickstream_legacy": "clickstream/year=*/month=*/*.parquet",
    "clickstream_platform": "clickstream/ingest_date=*/*.parquet",
    "orders": "orders/export_date=*/*.parquet",
    "products": "reference/products.parquet",
}


def inspect_files(spark, data_root, group_name, pattern):
    """Inspect and group files by their Spark schema."""
    files = sorted(
        path for path in data_root.glob(pattern)
        if path.is_file()
    )

    print(f"\n## {group_name}\n")
    print(f"Pattern: `{pattern}`")
    print(f"Files found: {len(files):,}")

    if not files:
        print("ERROR: No files found.")
        return False

    schemas = defaultdict(list)
    failures = []

    for path in files:
        try:
            schema = (
                spark.read
                .option("basePath", str(path.parent))
                .parquet(str(path))
                .schema
            )
            schemas[schema.json()].append((path, schema))
        except Exception as error:
            failures.append((path, error))

    print(f"Distinct schemas: {len(schemas):,}")
    print(f"Failed files: {len(failures):,}\n")

    for number, group in enumerate(schemas.values(), start=1):
        first_path, schema = group[0]

        print(f"### Schema {number}: {len(group):,} files")
        print(f"First file: `{first_path.relative_to(data_root)}`\n")
        print("| Column | Spark type | Nullable |")
        print("|---|---|---|")

        for field in schema.fields:
            print(
                f"| {field.name} | "
                f"{field.dataType.simpleString()} | "
                f"{field.nullable} |"
            )

        print()

    for path, error in failures:
        print(
            f"ERROR: `{path.relative_to(data_root)}`: "
            f"{type(error).__name__}: {error}"
        )

    return not failures


def main():
    if len(sys.argv) != 2:
        print(
            "Usage: python 00_inspect_source_schemas.py <data folder>",
            file=sys.stderr,
        )
        return 2

    data_root = Path(sys.argv[1]).resolve()

    if not data_root.is_dir():
        print(f"Data folder not found: {data_root}", file=sys.stderr)
        return 2

    spark = None
    successful = True

    try:
        spark = (
            SparkSession.builder
            .appName("KloudKart-Source-Schema-Inspection")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

        print("# Kloud Kart source schema inspection")
        print(f"\nSource directory: `{data_root}`")

        for name, pattern in SOURCE_GROUPS.items():
            if not inspect_files(spark, data_root, name, pattern):
                successful = False

    except Exception as error:
        print(
            f"Inspection failed: {type(error).__name__}: {error}",
            file=sys.stderr,
        )
        successful = False

    finally:
        if spark is not None:
            spark.stop()

    if successful:
        print("\nRESULT: All expected source groups inspected successfully.")
        return 0

    print("\nRESULT: Inspection incomplete. Review the errors above.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
