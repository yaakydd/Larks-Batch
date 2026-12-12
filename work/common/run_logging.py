
"""Shared execution logging and run tracking for pipeline jobs."""

import json
import logging
import re
import time
import uuid

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from common.config import LOG_DIR


def utc_now():
    """Return the current UTC timestamp."""
    return datetime.now(timezone.utc).isoformat()


def safe_name(value):
    """Convert a name into a safe filename component."""
    return re.sub(r"[^a-zA-Z0-9_-]+", "_", str(value)).strip("_")


def write_run_record(record, record_path):
    """Save a run record using an atomic file replacement."""
    temporary_path = record_path.with_suffix(".tmp")

    with temporary_path.open("w", encoding="utf-8") as file:
        json.dump(record, file, indent=2, default=str)
        file.write("\n")

    temporary_path.replace(record_path)


def create_logger(name, log_path):
    """Create a logger that writes to the console and a file."""
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    for handler in (
        logging.FileHandler(log_path, encoding="utf-8"),
        logging.StreamHandler(),
    ):
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger


def record_run_metadata(logger, **metadata):
    """Add extra execution details to the run record."""
    logger.run_record["metadata"].update(metadata)
    write_run_record(logger.run_record, logger.record_path)
    logger.info("RUN_METADATA_UPDATED=%s", metadata)


def find_incomplete_runs(log_folder=None):
    """Return run records that have no terminal status."""
    log_folder = Path(log_folder or LOG_DIR)

    if not log_folder.exists():
        return []

    incomplete = []

    for path in log_folder.glob("*.json"):
        try:
            with path.open(encoding="utf-8") as file:
                record = json.load(file)

            if record.get("status") == "RUNNING":
                incomplete.append(record)

        except (OSError, json.JSONDecodeError):
            continue

    return incomplete


@contextmanager
def run_log(job_name, log_folder=None, **parameters):
    """Track one pipeline job execution."""
    log_folder = Path(log_folder or LOG_DIR)
    log_folder.mkdir(parents=True, exist_ok=True)

    run_id = (
        f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_"
        f"{uuid.uuid4().hex[:8]}"
    )
    safe_job = safe_name(job_name)

    log_path = log_folder / f"{safe_job}_{run_id}.log"
    record_path = log_folder / f"{safe_job}_{run_id}.json"

    logger = create_logger(f"{safe_job}.{run_id}", log_path)
    logger.run_id = run_id
    logger.log_path = log_path
    logger.record_path = record_path
    logger.run_record = {
        "job_name": job_name,
        "run_id": run_id,
        "status": "RUNNING",
        "started_at": utc_now(),
        "finished_at": None,
        "duration_seconds": None,
        "parameters": parameters,
        "metadata": {},
        "error_type": None,
        "error_message": None,
        "log_file": str(log_path),
    }

    start_clock = time.monotonic()

    try:
        write_run_record(logger.run_record, record_path)

        logger.info("JOB_STARTED | RUN_ID=%s", run_id)
        logger.info("JOB_NAME=%s", job_name)
        logger.info("PARAMETERS=%s", parameters)

        for previous in find_incomplete_runs(log_folder):
            if previous.get("run_id") != run_id:
                logger.warning(
                    "PREVIOUS_RUN_INCOMPLETE | JOB=%s | RUN_ID=%s",
                    previous.get("job_name"),
                    previous.get("run_id"),
                )

        yield logger

    except Exception as error:
        duration = time.monotonic() - start_clock

        logger.run_record.update({
            "status": "FAILED",
            "finished_at": utc_now(),
            "duration_seconds": round(duration, 3),
            "error_type": type(error).__name__,
            "error_message": str(error),
        })

        logger.exception("JOB_FAILED")
        write_run_record(logger.run_record, record_path)
        raise

    else:
        duration = time.monotonic() - start_clock

        logger.run_record.update({
            "status": "SUCCEEDED",
            "finished_at": utc_now(),
            "duration_seconds": round(duration, 3),
        })

        logger.info("JOB_SUCCEEDED | DURATION_SECONDS=%.3f", duration)
        write_run_record(logger.run_record, record_path)

    finally:
        for handler in logger.handlers[:]:
            handler.flush()
            handler.close()
            logger.removeHandler(handler)
