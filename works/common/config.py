"""Shared paths and settings for the Kloud Kart pipeline."""

import os
from pathlib import Path


# Docker mounts the host work/ folder at /home/jovyan/work.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
WORK_DIR = PROJECT_ROOT

# Docker-managed data and Iceberg locations.
DATA_DIR = Path("/home/jovyan/data")
WAREHOUSE_DIR = Path("/home/jovyan/lake/warehouse")
SPARK_EVENT_LOG_DIR = Path("/home/jovyan/lake/spark-events")

# Keep pipeline logs inside the mounted project folder.
LOG_DIR = WORK_DIR / "logs"


def get_cohort():
    """Return the cohort passed into the container by Docker Compose."""
    cohort = os.getenv("COHORT", "").strip()

    if not cohort:
        raise ValueError(
            "COHORT is missing. Set it in the host .env file "
            "and recreate the Spark service."
        )

    return cohort
