import json
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.config import config

CORE_EVENTS = {
    "task_created",
    "task_completed",
    "task_assigned",
    "comment_added",
    "file_uploaded",
    "board_created",
    "automation_created",
}
CONSUMPTION_EVENTS = {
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
    if event_type in CONSUMPTION_EVENTS:
        return "consumption"
    return "system"


def extract_property(properties: dict, key: str) -> str | None:
    """Extract a field from the properties dict, returning None if missing."""
    if properties and isinstance(properties, dict):
        return properties.get(key)
    return None


def _load_jsonl_file(jsonl_path: Path) -> list[dict]:
    """Load valid JSON objects from a newline-delimited JSON file."""
    records: list[dict] = []
    if not jsonl_path.exists():
        print(f"  [WARN] File not found: {jsonl_path}")
        return records

    with jsonl_path.open("r", encoding="utf-8") as file_handle:
        for line in file_handle:
            stripped_line = line.strip()
            if not stripped_line:
                continue
            try:
                records.append(json.loads(stripped_line))
            except json.JSONDecodeError:
                continue

    return records


def read_events_for_date_range(
    start_date: str,
    end_date: str,
    include_duplicates: bool = False,
    timestamp_col: str = "timestamp",
) -> pd.DataFrame:
    """Read events from config.events_path and filter between start_date and end_date (UTC)."""
    events_dir = config.events_path
    if not events_dir.exists():
        print(f"  [WARN] Events directory not found: {events_dir}")
        return pd.DataFrame()

    candidate_files = [events_dir / "eventos_producto.jsonl"]
    if include_duplicates:
        candidate_files.append(events_dir / "eventos_duplicados_sample.jsonl")

    all_events: list[dict] = []
    for file_path in candidate_files:
        file_records = _load_jsonl_file(file_path)
        print(f"  [READ] {len(file_records):,} records loaded from {file_path.name}")
        all_events.extend(file_records)

    if not all_events:
        return pd.DataFrame()

    df = pd.DataFrame(all_events)
    if timestamp_col not in df.columns:
        print(f"  [WARN] Column '{timestamp_col}' not found in events data")
        return pd.DataFrame()

    parsed_ts = pd.to_datetime(df[timestamp_col], utc=True, errors="coerce")
    start_ts = pd.Timestamp(f"{start_date} 00:00:00", tz="UTC")
    end_ts = pd.Timestamp(f"{end_date} 23:59:59.999999", tz="UTC")

    in_range_mask = parsed_ts.between(start_ts, end_ts, inclusive="both")
    filtered_df = df.loc[in_range_mask].copy()
    return filtered_df


def transform_events(df: pd.DataFrame, source_file: str) -> pd.DataFrame:
    """Apply event classification, property flattening, and ingestion metadata."""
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
    df["task_id"] = properties_series.apply(lambda props: extract_property(props, "task_id"))
    df["board_id"] = properties_series.apply(lambda props: extract_property(props, "board_id"))
    df["properties_json"] = properties_series.apply(
        lambda props: json.dumps(props) if isinstance(props, dict) and props else None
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
    """Keep the earliest occurrence of each event_id based on event_timestamp."""
    if df.empty:
        return df

    before_count = len(df)
    df = (
        df.sort_values("event_timestamp")
        .drop_duplicates(subset=["event_id"], keep="first")
        .copy()
    )
    after_count = len(df)
    if before_count > after_count:
        print(f"  [DEDUP] {before_count - after_count:,} duplicates removed")
    return df


def run_ingestion(
    start_date: str,
    end_date: str,
    include_duplicates: bool = False,
) -> None:
    """Ingest events from JSONL files for a date range and write staging Parquet."""
    print(f"=== Event ingestion: {start_date} to {end_date} ===")

    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")
    if end_dt < start_dt:
        raise ValueError("end_date must be greater than or equal to start_date")

    config.staging_output_path.mkdir(parents=True, exist_ok=True)

    raw_df = read_events_for_date_range(
        start_date=start_date,
        end_date=end_date,
        include_duplicates=include_duplicates,
    )

    if raw_df.empty:
        print("\n[ERROR] No events found in the specified date range")
        return

    source_label = (
        "data/events/eventos_producto.jsonl + eventos_duplicados_sample.jsonl"
        if include_duplicates
        else "data/events/eventos_producto.jsonl"
    )
    transformed_df = transform_events(raw_df, source_file=source_label)
    final_df = deduplicate(transformed_df)

    output_file = config.staging_output_path / "stg_product_events.parquet"
    final_df.to_parquet(output_file, index=False)

    print("\n=== SUMMARY ===")
    print(f"Total events: {len(final_df):,}")
    print(f"Date range: {start_date} to {end_date}")
    print(f"Unique users: {final_df['user_id'].nunique():,}")
    print(f"Categories: {final_df['event_category'].value_counts().to_dict()}")
    print(f"Output: {output_file}")


if __name__ == "__main__":
    run_ingestion("2024-10-02", "2024-10-08", include_duplicates=True)
