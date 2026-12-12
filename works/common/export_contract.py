"""Checks source export schemas against expected schemas."""


def schema_signature(schema):
    """Return column names, data types and nullability."""
    return {
        field.name: {
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in schema.fields
    }


def compare_schemas(expected, actual):
    """Find added, missing and changed fields."""
    added = sorted(set(actual) - set(expected))
    missing = sorted(set(expected) - set(actual))

    changed = {}

    for name in sorted(set(expected) & set(actual)):
        if expected[name] != actual[name]:
            changed[name] = {
                "expected": expected[name],
                "actual": actual[name],
            }

    return {
        "compatible": not missing and not changed,
        "added_columns": added,
        "missing_columns": missing,
        "changed_fields": changed,
    }


def assert_schema_compatible(expected, actual, dataset_name):
    """Stop the job when an expected field is missing or changed."""
    result = compare_schemas(expected, actual)

    if not result["compatible"]:
        raise ValueError(
            f"{dataset_name} schema mismatch: {result}"
        )

    return result
