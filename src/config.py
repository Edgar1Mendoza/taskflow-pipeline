import logging
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

# Si este archivo vive en /Users/edgar1mendoza/Documents/taskflow-pipeline/src/config.py,
# parent.parent apunta a /Users/edgar1mendoza/Documents/taskflow-pipeline
BASE_DIR: Path = Path(__file__).resolve().parent.parent
SRC_DIR: Path = Path(__file__).resolve().parent
LOG_DIR: Path = BASE_DIR / "logs"

LOG_FORMAT: str = "%(asctime)s - %(levelname)s - %(name)s - %(message)s"
LOG_FILE: str = "taskflow_pipeline.log"
LOG_FILE_PATH: Path = LOG_DIR / LOG_FILE

LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    handlers=[logging.FileHandler(LOG_FILE_PATH, encoding="utf-8"), logging.StreamHandler()],
)

logger = logging.getLogger("taskflow_config")


class Settings(BaseSettings):
    """Configuración centralizada de rutas y parámetros del pipeline TaskFlow."""

    base_dir: Path = Field(default=BASE_DIR, alias="TASKFLOW_BASE_DIR")
    src_dir: Path = Field(default=SRC_DIR, alias="TASKFLOW_SRC_DIR")
    data_dir: Path = Field(default=BASE_DIR / "data", alias="TASKFLOW_DATA_DIR")
    raw_path: Path = Field(default=BASE_DIR / "data" / "raw", alias="TASKFLOW_RAW_PATH")
    events_path: Path = Field(default=BASE_DIR / "data" / "events", alias="TASKFLOW_EVENTS_PATH")
    output_dir: Path = Field(default=BASE_DIR / "output", alias="TASKFLOW_OUTPUT_DIR")
    default_event_col: str = Field(default="event_type", alias="TASKFLOW_DEFAULT_EVENT_COL")
    default_timestamp_col: str = Field(
        default="timestamp", alias="TASKFLOW_DEFAULT_TIMESTAMP_COL"
    )

    @property
    def staging_output_path(self) -> Path:
        return self.output_dir / "staging"

    @property
    def default_events_jsonl_path(self) -> Path:
        return self.events_path / "eventos_producto.jsonl"

    model_config = SettingsConfigDict(
        env_file=BASE_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


try:
    config = Settings()
    logger.info("Successfully loaded TaskFlow settings")
except Exception as exc:
    logger.critical(f"Failed to load TaskFlow settings: {exc}")
    raise
