CREATE SCHEMA IF NOT EXISTS staging;


CREATE TABLE staging.stg_product_events (
    -- Event identification
    event_id          VARCHAR(32)    NOT NULL,
    event_type        VARCHAR(64)    NOT NULL,
    event_category    VARCHAR(16)    NOT NULL,

    -- Timestamps
    event_timestamp   TIMESTAMPTZ    NOT NULL,
    event_date        DATE           NOT NULL,

    -- User and workspace identifiers
    user_id           VARCHAR(32)    NOT NULL,
    workspace_id      VARCHAR(32)    NOT NULL,

    -- Optional identifiers for tasks and boards
    task_id           VARCHAR(32),
    board_id          VARCHAR(32),

    -- Raw JSON for additional properties
    properties_json   JSONB,

    -- Metadata for ingestion (traceability)
    ingested_at       TIMESTAMPTZ    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_file       VARCHAR(256),

    CONSTRAINT pk_stg_product_events PRIMARY KEY (event_id)
);

-- Common indices for queries by user and time range
CREATE INDEX idx_stg_product_events_user_id
    ON staging.stg_product_events (user_id);

CREATE INDEX idx_stg_product_events_event_timestamp
    ON staging.stg_product_events (event_timestamp);

CREATE INDEX idx_stg_product_events_event_date
    ON staging.stg_product_events (event_date);