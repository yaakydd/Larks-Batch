
"""Integration checks for the source profiling job.

Run: python work/tests/test_01_profile_source_data.py
"""

import importlib.util
import sys
import tempfile
from pathlib import Path

WORK_FOLDER = Path(__file__).resolve().parents[1]

sys.path.insert(0, str(WORK_FOLDER))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from common.spark_session import build_spark_session
from test_data_factory import write_tiny_dataset


JOB_PATH = WORK_FOLDER / "jobs" / "01_profile_source_data.py"

SPEC = importlib.util.spec_from_file_location(
    "profile_source_data",
    JOB_PATH,
)

PROFILE_JOB = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROFILE_JOB)


EXPECTED_DATASETS = {
    "legacy_clickstream",
    "platform_clickstream",
    "legacy_orders",
    "platform_orders",
    "products",
    "promotions",
    "finance_corrections",
}


def test_all_datasets_are_profiled():
    with tempfile.TemporaryDirectory() as folder:
        data_root = Path(folder) / "data"
        log_folder = Path(folder) / "logs"

        write_tiny_dataset(data_root)

        spark = build_spark_session(
            "test_profile_source_data",
            master="local[1]",
        )

        try:
            results = PROFILE_JOB.run(
                spark,
                data_root=data_root,
                log_folder=log_folder,
            )

            assert set(results) == EXPECTED_DATASETS

            for name, summary in results.items():
                assert summary["dataset"] == name
                assert summary["record_count"] == 3, (
                    f"{name}: expected 3 records, "
                    f"found {summary['record_count']}"
                )
                assert isinstance(summary["null_counts"], dict)
                assert summary["duplicate_keys"] is not None

            log_files = list(log_folder.glob("*.log"))
            assert len(log_files) == 1

            log_lines = log_files[0].read_text().splitlines()
            status_lines = [
                line for line in log_lines
                if "STATUS=" in line
            ]

            assert len(status_lines) == 1
            assert "STATUS=SUCCESS" in status_lines[0]

            assert any(
                "RUN_ID=" in line
                for line in log_lines
            )

        finally:
            spark.stop()


def test_missing_source_directory_is_logged_as_failed():
    with tempfile.TemporaryDirectory() as folder:
        data_root = Path(folder) / "missing_data"
        log_folder = Path(folder) / "logs"

        spark = build_spark_session(
            "test_profile_missing_data",
            master="local[1]",
        )

        try:
            try:
                PROFILE_JOB.run(
                    spark,
                    data_root=data_root,
                    log_folder=log_folder,
                )
            except FileNotFoundError:
                pass
            else:
                raise AssertionError(
                    "A missing source directory was accepted"
                )

            log_files = list(log_folder.glob("*.log"))
            assert len(log_files) == 1

            log_lines = log_files[0].read_text().splitlines()
            status_lines = [
                line for line in log_lines
                if "STATUS=" in line
            ]

            assert len(status_lines) == 1
            assert "STATUS=FAILED" in status_lines[0]

        finally:
            spark.stop()


if __name__ == "__main__":
    checks = [
        test_all_datasets_are_profiled,
        test_missing_source_directory_is_logged_as_failed,
    ]

    for check in checks:
        check()
        print(f"PASS {check.__name__}")
