
DROP TABLE IF EXISTS META.JOB_SCHEDULES;
CREATE TABLE META.QUARANTINE_EVENTS (
    job_id            String,
    run_id            String,
    dataset_id        String,
    stage             String,
    partition_date    String,
    source            String,
    quarantine_reason String,
    quarantine_timestamp DateTime64(3),
    raw_data          String
)
ENGINE = MergeTree
ORDER BY (partition_date, source, quarantine_timestamp)
