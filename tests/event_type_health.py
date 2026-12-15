# Monitor per-event-type tracking silence for TaskFlow events
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from src.config import config

LOG_DIR = (
    Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent)) / "data" / "logs"
)
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "event_type_health.log"

logger = logging.getLogger("taskflow_event_type_health")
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

EXPECTED_FREQUENT_TYPES = [
    "board_viewed",
    "task_created",
    "task_completed",
    "comment_added",
    "user_login",
    "task_assigned",
]


def _resolve_events_path() -> Path:
    staging_dir = getattr(
        config,
        "staging_output_path",
        Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent))
        / "data"
        / "processed",
    )
    return Path(staging_dir) / "stg_product_events.parquet"


def _normalize_reference_time(reference_time: datetime | None = None) -> datetime:
    if reference_time is None:
        return datetime.now(UTC)
    if reference_time.tzinfo is None:
        return reference_time.replace(tzinfo=UTC)
    return reference_time.astimezone(UTC)


def check_event_type_health(
    df: pd.DataFrame,
    max_silence_hours: float = 4.0,
    reference_time: datetime | None = None,
    expected_frequent: list[str] | None = None,
) -> list[dict[str, Any]]:

    ref_now = _normalize_reference_time(reference_time)
    target_types = expected_frequent or EXPECTED_FREQUENT_TYPES

    if df.empty or "event_type" not in df.columns or "event_timestamp" not in df.columns:
        return [
            {
                "event_type": event_type,
                "hours_silent": float("inf"),
                "status": "CRITICAL",
                "action": f"Verify with David whether tracking for {event_type} is still active (no events found)",
            }
            for event_type in target_types
        ]

    prepared = df[["event_type", "event_timestamp"]].copy()
    prepared["event_timestamp"] = pd.to_datetime(
        prepared["event_timestamp"], utc=True, errors="coerce"
    )
    prepared = prepared.dropna(subset=["event_type", "event_timestamp"])

    last_by_type = prepared.groupby("event_type", as_index=False).agg(
        last_seen=("event_timestamp", "max")
    )
    last_by_type["hours_since_last"] = (
        ref_now - last_by_type["last_seen"]
    ).dt.total_seconds() / 3600.0
    last_seen_map = dict(zip(last_by_type["event_type"], last_by_type["hours_since_last"]))

    alerts: list[dict[str, Any]] = []
    for event_type in target_types:
        if event_type not in last_seen_map:
            alerts.append(
                {
                    "event_type": event_type,
                    "hours_silent": float("inf"),
                    "status": "CRITICAL",
                    "action": f"Verify with David whether tracking for {event_type} is still active (never seen)",
                }
            )
            continue

        hours_silent = float(last_seen_map[event_type])
        if hours_silent > max_silence_hours:
            alerts.append(
                {
                    "event_type": event_type,
                    "hours_silent": round(hours_silent, 1),
                    "status": "CRITICAL",
                    "action": f"Verify with David whether tracking for {event_type} is still active",
                }
            )
        elif hours_silent > max_silence_hours / 2.0:
            alerts.append(
                {
                    "event_type": event_type,
                    "hours_silent": round(hours_silent, 1),
                    "status": "WARNING",
                    "action": "Monitor - could be off-peak low-activity hours",
                }
            )

    return alerts


def run_event_type_health(
    max_silence_hours: float = 4.0,
    reference_time: datetime | None = None,
) -> list[dict[str, Any]]:
    events_path = _resolve_events_path()
    ref_now = _normalize_reference_time(reference_time)

    logger.info("Starting event-type tracking health check")
    logger.info("Reading staging events from: %s", events_path)
    logger.info("Reference timestamp (UTC): %s", ref_now.isoformat())
    logger.info("Writing health check log to: %s", LOG_FILE)

    events = pd.read_parquet(events_path)
    tracking_alerts = check_event_type_health(
        events,
        max_silence_hours=max_silence_hours,
        reference_time=ref_now,
    )

    if tracking_alerts:
        lines = ["[!!] Tracking alerts detected:"]
        for alert in tracking_alerts:
            lines.append(
                f"  [{alert['status']}] {alert['event_type']}: {alert['hours_silent']}h without events"
            )
            lines.append(f"    Action: {alert['action']}")
        logger.warning("\n%s", "\n".join(lines))
    else:
        logger.info("[ok] All expected event types are emitting normally")

    return tracking_alerts


if __name__ == "__main__":
    run_event_type_health()
