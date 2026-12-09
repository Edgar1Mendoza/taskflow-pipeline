import json
from pathlib import Path

import pandas as pd

RAW_PATH = Path("/Users/edgar1mendoza/Documents/taskflow-pipeline/data/raw")
OUTPUT_PATH = Path("/Users/edgar1mendoza/Documents/taskflow-pipeline/data/processed")
OUTPUT_PATH.mkdir(parents=True, exist_ok=True)

CORE_EVENTS = {
    "task_created",
    "task_completed",
    "task_assigned",
    "comment_added",
    "file_uploaded",
    "board_created",
    "automation_created",
}
CONSUMO = {
    "board_viewed",
    "task_viewed",
    "search_performed",
    "filter_applied",
    "notification_clicked",
    "dashboard_viewed",
    "report_exported",
}


def classify_event(event_type: str) -> str:
    if event_type in CORE_EVENTS:
        return "core"
    elif event_type in CONSUMO:
        return "consumo"
    return "system"


def extract_property(properties: dict, key: str) -> str:
    if properties and isinstance(properties, dict):
        return properties.get(key)
    return None


def read_events_for_date(date_str: str) -> pd.DataFrame:
    all_events = []
    date_path = RAW_PATH / date_str.replace("-", "/")

    if not date_path.exists():
        print(f"  [WARN] No hay datos para {date_str}")
        return pd.DataFrame()

    for jsonl_file in sorted(date_path.glob("*.jsonl")):
        with open(jsonl_file, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    event = json.loads(line.strip())
                    all_events.append(event)
                except json.JSONDecodeError:
                    continue

    return pd.DataFrame(all_events)


def transform_events(df: pd.DataFrame, source_file: str) -> pd.DataFrame:
    if df.empty:
        return df

    df = df.copy()
    properties_series = (
        df["properties"]
        if "properties" in df.columns
        else pd.Series([None] * len(df), index=df.index)
    )

    df["event_category"] = df["event_type"].apply(classify_event)
    df["event_timestamp"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["event_date"] = df["event_timestamp"].dt.normalize()
    df["task_id"] = properties_series.apply(lambda p: extract_property(p, "task_id"))
    df["board_id"] = properties_series.apply(lambda p: extract_property(p, "board_id"))
    df["properties_json"] = properties_series.apply(
        lambda p: json.dumps(p) if isinstance(p, dict) and p else None
    )
    df["ingested_at"] = pd.Timestamp.now(tz="UTC")
    df["source_file"] = source_file

    columns = [
        "event_id",
        "event_type",
        "event_category",
        "event_timestamp",
        "event_date",
        "user_id",
        "workspace_id",
        "task_id",
        "board_id",
        "properties_json",
        "ingested_at",
        "source_file",
    ]
    return df[columns]


def deduplicate(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df

    before = len(df)
    df = (
        df.sort_values("event_timestamp")
        .drop_duplicates(subset=["event_id"], keep="first")
        .copy()
    )
    after = len(df)
    if before > after:
        print(f"  [DEDUP] {before - after:,} duplicados eliminados")
    return df
