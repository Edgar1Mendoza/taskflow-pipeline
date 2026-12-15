# Simulated Kafka consumer lag and landing directory health checks
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.config import config

LOG_DIR = (
    Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent)) / "data" / "logs"
)
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "kafka_health.log"

logger = logging.getLogger("taskflow_kafka_health")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(name)s - %(message)s")
    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(formatter)
    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    logger.addHandler(stream_handler)


def _default_state_file() -> Path:
    raw_dir = getattr(
        config,
        "raw_path",
        Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent))
        / "data"
        / "raw",
    )
    return Path(raw_dir) / "kafka_state.json"


def _default_landing_path() -> Path:
    if getattr(config, "events_path", None) is not None:
        events_path = Path(config.events_path)
        return events_path.parent if events_path.is_file() else events_path
    raw_dir = getattr(
        config,
        "raw_path",
        Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent))
        / "data"
        / "raw",
    )
    return Path(raw_dir)


def get_consumer_lag(state_file: str | Path | None = None) -> dict[str, Any]:

    target_path = Path(state_file) if state_file is not None else _default_state_file()
    now_utc = datetime.now(UTC)

    if not target_path.exists():
        logger.warning("Kafka state file not found: %s", target_path)
        return {
            "check": "kafka_consumer_lag",
            "status": "CRITICAL",
            "total_lag": 0,
            "partitions": [],
            "message": f"State file not found: {target_path}",
            "timestamp": now_utc.isoformat(),
        }

    try:
        with target_path.open("r", encoding="utf-8") as handle:
            state = json.load(handle)
    except (json.JSONDecodeError, OSError) as exc:
        logger.error("Failed reading Kafka state file %s: %s", target_path, exc)
        return {
            "check": "kafka_consumer_lag",
            "status": "CRITICAL",
            "total_lag": 0,
            "partitions": [],
            "message": f"Invalid or unreadable state file: {target_path}",
            "timestamp": now_utc.isoformat(),
        }

    total_lag = 0
    partition_lags: list[dict[str, Any]] = []

    for partition in state.get("partitions", []):
        latest_offset = int(partition.get("latest_offset", 0))
        consumer_offset = int(partition.get("consumer_offset", 0))
        lag = max(0, latest_offset - consumer_offset)
        total_lag += lag
        partition_lags.append(
            {
                "partition": partition.get("id"),
                "lag": lag,
                "latest_offset": latest_offset,
                "consumer_offset": consumer_offset,
            }
        )

    if total_lag > 10_000:
        status = "CRITICAL"
    elif total_lag > 1_000:
        status = "WARNING"
    else:
        status = "OK"

    result = {
        "check": "kafka_consumer_lag",
        "status": status,
        "total_lag": total_lag,
        "partitions": partition_lags,
        "message": f"Total lag: {total_lag:,} messages ({status})",
        "timestamp": now_utc.isoformat(),
    }
    logger.info("[%s] %s", status, result["message"])
    return result


def check_s3_landing(
    landing_path: str | Path | None = None,
    max_age_minutes: int = 60,
) -> dict[str, Any]:

    target_dir = Path(landing_path) if landing_path is not None else _default_landing_path()
    now_utc = datetime.now(UTC)

    if not target_dir.exists():
        logger.warning("Landing path does not exist: %s", target_dir)
        return {
            "check": "s3_landing",
            "status": "CRITICAL",
            "message": f"Path does not exist: {target_dir}",
            "timestamp": now_utc.isoformat(),
        }

    jsonl_files = sorted(
        target_dir.glob("**/*.jsonl"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )

    if not jsonl_files:
        logger.warning("No JSONL files found under landing path: %s", target_dir)
        return {
            "check": "s3_landing",
            "status": "CRITICAL",
            "message": f"No JSONL files found in path: {target_dir}",
            "timestamp": now_utc.isoformat(),
        }

    latest_file = jsonl_files[0]
    latest_mtime = datetime.fromtimestamp(latest_file.stat().st_mtime, tz=UTC)
    age_minutes = max(0.0, (now_utc - latest_mtime).total_seconds() / 60.0)

    if age_minutes > max_age_minutes * 2:
        status = "CRITICAL"
    elif age_minutes > max_age_minutes:
        status = "WARNING"
    else:
        status = "OK"

    result = {
        "check": "s3_landing",
        "status": status,
        "latest_file": latest_file.name,
        "age_minutes": round(age_minutes),
        "message": f"Latest file: {latest_file.name} ({age_minutes:.0f} min ago)",
        "timestamp": now_utc.isoformat(),
    }
    logger.info("[%s] %s", status, result["message"])
    return result


def run_health_checks(
    state_file: str | Path | None = None,
    landing_path: str | Path | None = None,
    max_age_minutes: int = 60,
) -> list[dict[str, Any]]:
    logger.info("Starting Kafka and landing health checks")
    logger.info("Writing health check log to: %s", LOG_FILE)
    results = [
        get_consumer_lag(state_file=state_file),
        check_s3_landing(landing_path=landing_path, max_age_minutes=max_age_minutes),
    ]
    return results


if __name__ == "__main__":
    run_health_checks()
