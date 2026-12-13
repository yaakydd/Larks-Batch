
"""Stage 1: Inspect distinct schemas in the raw Parquet sources.

Reads Parquet file metadata only. It does not process or modify raw records.
"""

import sys
from collections import defaultdict
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common import config


SOURCE_GROUPS = {
    "clickstream_legacy": str(
        Path(config.CLICKSTREAM_FILES[0]).relative_to(config.DATA_DIR)
    ),
    "clickstream_platform": str(
        Path(config.CLICKSTREAM_FILES[1]).relative_to(config.DATA_DIR)
    ),
    "orders": str(
        Path(config.ORDER_FILES).relative_to(config.DATA_DIR)
    ),
    "products": str(
        Path(config.PRODUCTS_FILE).relative_to(config.DATA_DIR)
    ),
}


def schema_signature(schema):
    """Create a consistent identity for a complete Parquet schema."""
    return tuple(
        (field.name, str(field.type), field.nullable)
        for field in schema
    )


def inspect_files(data_root, group_name, pattern):
    """Inspect and group files that share the same schema."""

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
            schema = pq.read_schema(path)
            signature = schema_signature(schema)
            schemas[signature].append(path)

        except Exception as error:
            failures.append((path, error))

    print(f"Distinct schemas: {len(schemas):,}")
    print(f"Failed files: {len(failures):,}\n")

    for number, (signature, group_files) in enumerate(
        schemas.items(), start=1
    ):
        print(f"### Schema {number}: {len(group_files):,} files")
        print(
            f"First file: "
            f"`{group_files[0].relative_to(data_root)}`\n"
        )

        print("| Column | Type | Nullable |")
        print("|---|---|---|")

        for column_name, column_type, nullable in signature:
            print(
                f"| {column_name} | "
                f"{column_type} | "
                f"{nullable} |"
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
        print(
            f"Data folder not found: {data_root}",
            file=sys.stderr,
        )
        return 2

    print("# Kloud Kart source schema inspection")
    print(f"\nSource directory: `{data_root}`")

    successful = True

    for group_name, pattern in SOURCE_GROUPS.items():
        if not inspect_files(data_root, group_name, pattern):
            successful = False

    if successful:
        print(
            "\nRESULT: All expected source groups inspected successfully."
        )
        return 0

    print("\nRESULT: Inspection incomplete. Review the errors above.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
