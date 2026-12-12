# Stage 00: What is the structure of the source data?
## Problem: Performance optimisation and efficiency when reading the files.


#!/usr/bin/env python3
"""
Stage 1: Inspect every distinct Parquet schema in the raw source data.

Uses Spark to read Parquet schema metadata.
Does not collect data rows or modify source files.

Usage inside the Spark container:

    python /home/jovyan/work/jobs/00_inspect_source_schemas.py \
        /home/jovyan/data/dev

Exit codes:
    0 = All expected source groups and files inspected successfully.
    1 = One or more source groups are missing or files failed inspection.
    2 = Invalid command-line arguments or source directory.
"""

import json
import sys
from collections import defaultdict
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DataType


# These patterns must match the directory layout produced
# by the supplied generate_history.py file.
SOURCE_GROUPS = {
    "clickstream, legacy layout (year=/month=)": (
        "clickstream/year=*/month=*/*.parquet"
    ),
    "clickstream, platform layout (ingest_date=)": (
        "clickstream/ingest_date=*/*.parquet"
    ),
    "orders (export_date=)": (
        "orders/export_date=*/*.parquet"
    ),
    "products": (
        "reference/products.parquet"
    ),
}


def read_data_root_from_command_line():
    """Validate and return the source data directory."""

    if len(sys.argv) != 2:
        print(
            "Usage: python 00_inspect_source_schemas.py <data folder>",
            file=sys.stderr,
        )
        return None

    data_root = Path(sys.argv[1]).resolve()

    if not data_root.is_dir():
        print(
            f"Data folder not found: {data_root}",
            file=sys.stderr,
        )
        return None

    return data_root


def find_files(data_root, pattern):
    """Find all Parquet files matching a source pattern."""

    return sorted(
        path
        for path in data_root.glob(pattern)
        if path.is_file()
    )


def inspect_file_schema(spark, file_path):
    """
    Read one Parquet file's schema using Spark.

    No data rows are collected. Spark reads the Parquet
    schema metadata.
    """

    dataframe = spark.read.parquet(str(file_path))

    return dataframe.schema.json()


def files_per_distinct_schema(spark, file_paths):
    """Group files by their complete Spark schema."""

    files_by_schema = defaultdict(list)
    failed_files = []

    for file_path in file_paths:
        try:
            schema_json = inspect_file_schema(
                spark,
                file_path,
            )

            files_by_schema[schema_json].append(file_path)

        except Exception as error:
            error_message = str(error).splitlines()

            failed_files.append({
                "path": file_path,
                "error": (
                    error_message[0]
                    if error_message
                    else type(error).__name__
                ),
                "error_type": type(error).__name__,
            })

    return files_by_schema, failed_files


def format_data_type(data_type_json):
    """Convert Spark's JSON data type into readable Spark syntax."""

    data_type = DataType.fromJson(data_type_json)

    return data_type.simpleString()


def print_schema_markdown(schema_json):
    """Print a Spark schema as a readable Markdown table."""

    schema = json.loads(schema_json)

    print("| Column | Spark data type | Nullable |")
    print("|---|---|---|")

    for field in schema["fields"]:
        name = field["name"].replace("|", "\\|")

        data_type = format_data_type(
            field["type"]
        ).replace("|", "\\|")

        nullable = field["nullable"]

        print(f"| {name} | {data_type} | {nullable} |")


def inspect_source_group(
    spark,
    data_root,
    group_name,
    pattern,
):
    """Inspect and report all files in one expected source group."""

    print(f"\n## {group_name}\n")

    file_paths = find_files(
        data_root,
        pattern,
    )

    if not file_paths:
        print(f"Expected source pattern: `{pattern}`")
        print("ERROR: No files matched this expected source group.\n")

        return False

    files_by_schema, failed_files = files_per_distinct_schema(
        spark,
        file_paths,
    )

    successful_count = sum(
        len(files)
        for files in files_by_schema.values()
    )

    print(f"Expected pattern: `{pattern}`")
    print(f"Files found: {len(file_paths):,}")
    print(f"Files inspected successfully: {successful_count:,}")
    print(f"Distinct schemas: {len(files_by_schema):,}")
    print(f"Files that failed inspection: {len(failed_files):,}\n")

    # Sort schema groups to make reports consistent between runs.
    sorted_schema_groups = sorted(
        files_by_schema.items(),
        key=lambda item: item[0],
    )

    for schema_number, (schema_json, group_files) in enumerate(
        sorted_schema_groups,
        start=1,
    ):
        relative_path = group_files[0].relative_to(data_root)

        print(
            f"### Schema {schema_number}: "
            f"{len(group_files):,} files\n"
        )

        print(f"First file: `{relative_path}`\n")

        print_schema_markdown(schema_json)

        print()

    if failed_files:
        print("### Files that could not be inspected\n")

        for failure in failed_files:
            relative_path = failure["path"].relative_to(data_root)

            print(
                f"- `{relative_path}`: "
                f"{failure['error_type']}: "
                f"{failure['error']}"
            )

        print()

    return not failed_files


def main():
    """Run the source schema inspection."""

    data_root = read_data_root_from_command_line()

    if data_root is None:
        return 2

    print("# Kloud Kart source schema inspection")
    print(f"\nSource directory: `{data_root}`\n")

    spark = None
    all_groups_successful = True

    try:
        spark = (
            SparkSession.builder
            .appName("KloudKart-Source-Schema-Inspection")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        for group_name, pattern in SOURCE_GROUPS.items():
            group_successful = inspect_source_group(
                spark,
                data_root,
                group_name,
                pattern,
            )

            if not group_successful:
                all_groups_successful = False

    except Exception as error:
        print(
            f"\nERROR: Schema inspection could not complete: "
            f"{type(error).__name__}: {error}",
            file=sys.stderr,
        )

        return 1

    finally:
        if spark is not None:
            spark.stop()

    print("\n## Inspection summary\n")

    if all_groups_successful:
        print("RESULT: All expected source groups were inspected successfully.")
        return 0

    print(
        "RESULT: Inspection incomplete. "
        "Review missing source groups or failed files above."
    )

    return 1


if __name__ == "__main__":
    sys.exit(main())
