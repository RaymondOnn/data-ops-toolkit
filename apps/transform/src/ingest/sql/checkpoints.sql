
-- @include ../common/create_schema.sql
CREATE TABLE IF NOT EXIST {table_name} (
    job_name       STRING NOT NULL,
    source_name    STRING NOT NULL,
    checkpoint     STRING,
    checkpoint_type STRING,
    updated_at     TIMESTAMP,
    updated_by_run STRING
)
USING DELTA;
