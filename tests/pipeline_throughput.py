# Measure pipeline throughput and render unified health dashboard
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from src.config import config
from tests.kafka_health import check_s3_landing, get_consumer_lag

LOG_DIR = (
    Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent)) / "data" / "logs"
)
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "pipeline_throughput.log"

logger = logging.getLogger("taskflow_pipeline_health")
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


def _resolve_output_dir() -> Path:
    return Path(
        getattr(
            config,
            "staging_output_path",
            Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent))
            / "data"
            / "processed",
        )
    )


def _normalize_reference_time(reference_time: datetime | None = None) -> datetime:
    if reference_time is None:
        return datetime.now(UTC)
    if reference_time.tzinfo is None:
        return reference_time.replace(tzinfo=UTC)
    return reference_time.astimezone(UTC)


def check_pipeline_throughput(
    output_path: str | Path | None = None,
    window_minutes: int = 60,
    reference_time: datetime | None = None,
) -> dict[str, Any]:

    target_dir = Path(output_path) if output_path is not None else _resolve_output_dir()
    ref_now = _normalize_reference_time(reference_time)

    if not target_dir.exists():
        logger.warning("Output directory does not exist: %s", target_dir)
        return {
            "check": "pipeline_throughput",
            "status": "CRITICAL",
            "events_per_minute": 0.0,
            "events_last_window": 0,
            "message": f"Output path does not exist: {target_dir}",
        }

    parquet_files = sorted(
        target_dir.glob("*.parquet"),
        key=lambda p: p.stat().st_mtime,
    )
    if not parquet_files:
        logger.warning("No Parquet output files found in: %s", target_dir)
        return {
            "check": "pipeline_throughput",
            "status": "CRITICAL",
            "events_per_minute": 0.0,
            "events_last_window": 0,
            "message": "No output Parquet files found",
        }

    latest_file = parquet_files[-1]
    df = pd.read_parquet(latest_file)

    if df.empty or "ingested_at" not in df.columns:
        logger.warning("Empty DataFrame or missing ingested_at in %s", latest_file)
        return {
            "check": "pipeline_throughput",
            "status": "CRITICAL",
            "events_per_minute": 0.0,
            "events_last_window": 0,
            "message": f"Missing ingested_at or empty output in {latest_file.name}",
        }

    df["ingested_at"] = pd.to_datetime(df["ingested_at"], utc=True, errors="coerce")
    window_start = ref_now - timedelta(minutes=window_minutes)
    recent = df[df["ingested_at"] >= window_start]

    events_per_minute = (len(recent) / window_minutes) if window_minutes > 0 else 0.0

    # Empirical TaskFlow baseline: ~584 events/day on average (~0.75/min during
    # business hours, near zero overnight). Low volume makes 1-minute thresholds noisy,
    # so we evaluate a 60-minute window instead.
    if events_per_minute == 0:
        status = "CRITICAL"
    elif events_per_minute < 0.2:
        status = "WARNING"
    else:
        status = "OK"

    return {
        "check": "pipeline_throughput",
        "status": status,
        "events_per_minute": round(events_per_minute, 2),
        "events_last_window": len(recent),
        "message": f"{events_per_minute:.2f} events/min (expected: ~0.75/min during business hours)",
    }


def run_health_dashboard(
    state_file: str | Path | None = None,
    landing_path: str | Path | None = None,
    output_path: str | Path | None = None,
    window_minutes: int = 60,
    reference_time: datetime | None = None,
) -> list[dict[str, Any]]:
    ref_now = _normalize_reference_time(reference_time)
    checks = [
        get_consumer_lag(state_file=state_file),
        check_s3_landing(landing_path=landing_path),
        check_pipeline_throughput(
            output_path=output_path,
            window_minutes=window_minutes,
            reference_time=ref_now,
        ),
    ]

    status_icons = {"OK": "[ok]", "WARNING": "[!]", "CRITICAL": "[!!]"}
    lines = [
        "=" * 60,
        f"PIPELINE HEALTH DASHBOARD - {ref_now.isoformat()}",
        "=" * 60,
    ]

    for check in checks:
        icon = status_icons.get(check["status"], "[?]")
        lines.append(f"\n{icon} {check['check']}")
        lines.append(f"   Status: {check['status']}")
        lines.append(f"   {check['message']}")

    critical = [c for c in checks if c["status"] == "CRITICAL"]
    lines.append(f"\n{'=' * 60}")
    if critical:
        lines.append(f"[!!] {len(critical)} CRITICAL CHECKS - INVESTIGATE")
    else:
        lines.append("[ok] All systems operating normally")

    logger.info("\n%s", "\n".join(lines))
    return checks


if __name__ == "__main__":
    run_health_dashboard()
