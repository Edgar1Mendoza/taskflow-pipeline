# Data quality alerting checks for TaskFlow product events
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import NamedTuple

import pandas as pd

from src.config import config

LOG_DIR = (
    Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent)) / "data" / "logs"
)
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "data_quality_alerts.log"

logger = logging.getLogger("taskflow_dq_alerts")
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


class AlertResult(NamedTuple):
    check_name: str
    status: str
    message: str
    value: float
    threshold: float


def _resolve_events_path() -> Path:
    staging_dir = getattr(
        config,
        "staging_output_path",
        Path(getattr(config, "base_dir", Path("."))) / "data" / "processed",
    )
    return Path(staging_dir) / "stg_product_events.parquet"


def _normalize_reference_time(reference_time: datetime | None = None) -> datetime:
    if reference_time is None:
        return datetime.now(UTC)
    if reference_time.tzinfo is None:
        return reference_time.replace(tzinfo=UTC)
    return reference_time.astimezone(UTC)


def _prepare_events_df(df: pd.DataFrame) -> pd.DataFrame:
    prepared = df.copy()
    if "event_timestamp" in prepared.columns:
        prepared["event_timestamp"] = pd.to_datetime(
            prepared["event_timestamp"], utc=True, errors="coerce"
        )
    return prepared


def check_volume(
    df: pd.DataFrame,
    window_hours: int = 1,
    reference_time: datetime | None = None,
) -> AlertResult:

    ref_now = _normalize_reference_time(reference_time)
    if df.empty or "event_timestamp" not in df.columns:
        return AlertResult(
            "volume",
            "CRITICAL",
            f"0 events in the last {window_hours}h (empty dataset or missing timestamp)",
            0.0,
            5.0,
        )

    prepared = _prepare_events_df(df)
    window_start = ref_now - timedelta(hours=window_hours)
    recent = prepared[prepared["event_timestamp"] >= window_start]
    volume = len(recent)

    if volume == 0:
        return AlertResult(
            "volume",
            "CRITICAL",
            f"0 events in the last {window_hours}h",
            0.0,
            5.0,
        )
    if volume < 5:
        return AlertResult(
            "volume",
            "CRITICAL",
            f"Only {volume} events (expected: 20-130/h during business hours)",
            float(volume),
            5.0,
        )
    if volume < 20:
        return AlertResult(
            "volume",
            "WARNING",
            f"{volume} events (expected: 20-130/h during business hours)",
            float(volume),
            20.0,
        )
    return AlertResult(
        "volume",
        "OK",
        f"{volume} events in {window_hours}h",
        float(volume),
        20.0,
    )


def check_freshness(
    df: pd.DataFrame,
    max_lag_minutes: int = 30,
    reference_time: datetime | None = None,
) -> AlertResult:

    ref_now = _normalize_reference_time(reference_time)
    if df.empty or "event_timestamp" not in df.columns:
        return AlertResult(
            "freshness",
            "CRITICAL",
            "No event timestamps available to evaluate freshness",
            float("inf"),
            120.0,
        )

    prepared = _prepare_events_df(df)
    latest = prepared["event_timestamp"].max()
    if pd.isna(latest):
        return AlertResult(
            "freshness",
            "CRITICAL",
            "All event_timestamp values are null/invalid",
            float("inf"),
            120.0,
        )

    lag_minutes = (ref_now - latest.to_pydatetime()).total_seconds() / 60.0

    if lag_minutes > 120:
        return AlertResult(
            "freshness",
            "CRITICAL",
            f"Latest event was {lag_minutes:.0f} min ago",
            lag_minutes,
            120.0,
        )
    if lag_minutes > max_lag_minutes:
        return AlertResult(
            "freshness",
            "WARNING",
            f"Latest event was {lag_minutes:.0f} min ago",
            lag_minutes,
            float(max_lag_minutes),
        )
    return AlertResult(
        "freshness",
        "OK",
        f"Lag: {lag_minutes:.0f} min",
        lag_minutes,
        float(max_lag_minutes),
    )


def check_distribution(
    df: pd.DataFrame,
    window_hours: int = 24,
    reference_time: datetime | None = None,
) -> AlertResult:

    ref_now = _normalize_reference_time(reference_time)
    expected_types = [
        "board_viewed",
        "task_created",
        "task_completed",
        "comment_added",
        "user_login",
    ]

    if df.empty or "event_timestamp" not in df.columns or "event_type" not in df.columns:
        return AlertResult(
            "distribution",
            "CRITICAL",
            f"Missing required columns or empty dataset; missing types: {expected_types}",
            float(len(expected_types)),
            0.0,
        )

    prepared = _prepare_events_df(df)
    window_start = ref_now - timedelta(hours=window_hours)
    recent = prepared[prepared["event_timestamp"] >= window_start]
    present_types = set(recent["event_type"].dropna().unique())

    missing = [et for et in expected_types if et not in present_types]
    if missing:
        return AlertResult(
            "distribution",
            "CRITICAL",
            f"Missing event types: {missing}",
            float(len(missing)),
            0.0,
        )
    return AlertResult(
        "distribution",
        "OK",
        "All expected event types present",
        0.0,
        0.0,
    )


def check_duplicates(df: pd.DataFrame, max_ratio: float = 0.02) -> AlertResult:

    total = len(df)
    if total == 0 or "event_id" not in df.columns:
        return AlertResult(
            "duplicates",
            "OK",
            "Duplicates: 0.0% (no events to evaluate)",
            0.0,
            max_ratio,
        )

    dupes = int(df["event_id"].duplicated().sum())
    ratio = dupes / total

    if ratio > 0.05:
        return AlertResult(
            "duplicates",
            "CRITICAL",
            f"Duplicate ratio: {ratio:.1%} ({dupes:,}/{total:,})",
            ratio,
            0.05,
        )
    if ratio > max_ratio:
        return AlertResult(
            "duplicates",
            "WARNING",
            f"Duplicate ratio: {ratio:.1%} ({dupes:,}/{total:,})",
            ratio,
            max_ratio,
        )
    return AlertResult(
        "duplicates",
        "OK",
        f"Duplicates: {ratio:.1%}",
        ratio,
        max_ratio,
    )


def run_all_checks(
    df: pd.DataFrame,
    reference_time: datetime | None = None,
) -> list[AlertResult]:
    ref_now = _normalize_reference_time(reference_time)
    results = [
        check_volume(df, reference_time=ref_now),
        check_freshness(df, reference_time=ref_now),
        check_distribution(df, reference_time=ref_now),
        check_duplicates(df),
    ]

    status_icons = {"OK": "[ok]", "WARNING": "[!]", "CRITICAL": "[!!]"}
    report_lines = [
        "=== DATA QUALITY REPORT ===",
        f"Reference timestamp (UTC): {ref_now.isoformat()}",
        f"Analyzed events: {len(df):,}",
        "",
    ]
    for result in results:
        icon = status_icons.get(result.status, "[?]")
        report_lines.append(
            f"  {icon} [{result.status:8}] {result.check_name}: {result.message}"
        )

    critical = [r for r in results if r.status == "CRITICAL"]
    if critical:
        report_lines.append(
            f"\n[!!] {len(critical)} CRITICAL ALERTS -- immediate action required"
        )

    logger.info("\n%s", "\n".join(report_lines))
    return results


def run_from_staging(reference_time: datetime | None = None) -> list[AlertResult]:
    events_path = _resolve_events_path()
    logger.info("Loading staging events for data quality checks from: %s", events_path)
    df = pd.read_parquet(events_path)
    return run_all_checks(df, reference_time=reference_time)


if __name__ == "__main__":
    run_from_staging()
