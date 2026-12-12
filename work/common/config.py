
"""Shared settings for the Kloud Kart 05A pipeline."""

import os
from pathlib import Path


# Project and infrastructure paths
WORK_DIR = Path(__file__).resolve().parents[1]

DATA_DIR = Path(
    os.getenv("DATASET_DIR", "/home/jovyan/data/history")
)

WAREHOUSE_DIR = Path("/home/jovyan/lake/warehouse")
SPARK_EVENT_LOG_DIR = Path("/home/jovyan/lake/spark-events")
LOG_DIR = WORK_DIR / "logs"


# Raw source files
CLICKSTREAM_FILES = (
    str(DATA_DIR / "clickstream/year=*/month=*/*.parquet"),
    str(DATA_DIR / "clickstream/ingest_date=*/*.parquet"),
)

ORDER_FILES = str(DATA_DIR / "orders/export_date=*/*.parquet")

PRODUCTS_FILE = str(DATA_DIR / "reference/products.parquet")
PROMOTIONS_FILE = str(DATA_DIR / "reference/promotions.csv")
CORRECTIONS_FILE = str(DATA_DIR / "corrections/finance_corrections.csv")


def get_cohort():
    """Return the cohort configured through Docker Compose."""
    cohort = os.getenv("COHORT", "").strip()

    if not cohort:
        raise ValueError(
            "COHORT is missing. Set it in the host .env file "
            "and recreate the Spark service."
        )

    return cohort
