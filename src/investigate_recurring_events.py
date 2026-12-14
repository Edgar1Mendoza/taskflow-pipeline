# Investigate anomalous recurring task events with shifted timestamps
import json
import logging
from pathlib import Path

import pandas as pd

from src.config import config

CUTOFF_DATE = pd.Timestamp("2024-09-30", tz="UTC")

LOG_DIR = (
    Path(getattr(config, "base_dir", Path(__file__).resolve().parent.parent)) / "data" / "logs"
)
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "investigate_recurring_events.log"

logger = logging.getLogger("taskflow_recurring_audit")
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


def _resolve_events_path() -> Path:
    staging_dir = getattr(
        config,
        "staging_output_path",
        Path(getattr(config, "base_dir", Path("."))) / "data" / "processed",
    )
    return Path(staging_dir) / "stg_product_events.parquet"


def is_recurring(props_value: object) -> bool:
    if props_value is None or (isinstance(props_value, float) and pd.isna(props_value)):
        return False
    try:
        props = json.loads(props_value) if isinstance(props_value, str) else props_value
        if not isinstance(props, dict):
            return False
        return bool(props.get("is_recurring", False))
    except (json.JSONDecodeError, TypeError, AttributeError):
        return False


def run_investigation() -> pd.DataFrame:
    events_path = _resolve_events_path()
    logger.info("Starting recurring events anomaly investigation")
    logger.info("Reading staging events from: %s", events_path)
    logger.info("Cutoff reference date (UTC): %s", CUTOFF_DATE.isoformat())
    logger.info("Writing audit log to: %s", LOG_FILE)

    events = pd.read_parquet(events_path)
    events["event_timestamp"] = pd.to_datetime(
        events["event_timestamp"], utc=True, errors="coerce"
    )

    events["is_recurring"] = events["properties_json"].apply(is_recurring)
    recurring_events = events[events["is_recurring"]].copy()

    affected_workspaces = (
        recurring_events["workspace_id"].nunique()
        if "workspace_id" in recurring_events.columns
        else 0
    )
    event_type_counts = recurring_events["event_type"].value_counts()

    logger.info(
        "Recurring events (shifted +14d timestamp): %s",
        f"{len(recurring_events):,}",
    )
    logger.info("Affected event types:\n%s", event_type_counts.to_string())
    logger.info("Affected workspaces: %s", f"{affected_workspaces:,}")

    post_cutoff_events = recurring_events[recurring_events["event_timestamp"] > CUTOFF_DATE]
    logger.info(
        "Recurring events after cutoff date (%s): %s",
        CUTOFF_DATE.strftime("%Y-%m-%d"),
        f"{len(post_cutoff_events):,}",
    )
    logger.info(
        "Only tail-end events cross the cutoff; earlier +14d events still fall within range, "
        "so flagging via is_recurring is more reliable than timestamp filtering alone."
    )

    return recurring_events


if __name__ == "__main__":
    run_investigation()
