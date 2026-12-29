CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

CREATE TABLE IF NOT EXISTS staging.k8s_queue
(
    timestamp Nullable(String),
    cluster_name Nullable(String),

    requests_per_second Nullable(String),
    requests_per_1min Nullable(String),
    concurrent_users Nullable(String),

    cpu_utilization_pct Nullable(String),
    memory_utilization_pct Nullable(String),
    gpu_utilization_pct Nullable(String),
    gpus_in_use Nullable(String),
    active_pods Nullable(String),

    is_job_churn_spike Nullable(String),
    is_flash_event_spike Nullable(String),
    is_outage_event Nullable(String),
    is_memleak_event Nullable(String),
    memory_leak_active Nullable(String),
    is_overload_event Nullable(String),
    spike_multiplier Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'k8s_stream',
    kafka_group_name = 'clickhouse_k8s_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 10000,
    kafka_max_block_size = 10000;

CREATE TABLE IF NOT EXISTS staging.k8s_raw
(
    timestamp Nullable(String),
    cluster_name Nullable(String),

    requests_per_second Nullable(String),
    requests_per_1min Nullable(String),
    concurrent_users Nullable(String),

    cpu_utilization_pct Nullable(String),
    memory_utilization_pct Nullable(String),
    gpu_utilization_pct Nullable(String),
    gpus_in_use Nullable(String),
    active_pods Nullable(String),

    is_job_churn_spike Nullable(String),
    is_flash_event_spike Nullable(String),
    is_outage_event Nullable(String),
    is_memleak_event Nullable(String),
    memory_leak_active Nullable(String),
    is_overload_event Nullable(String),
    spike_multiplier Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

CREATE MATERIALIZED VIEW IF NOT EXISTS staging.mv_k8s_kafka TO staging.k8s_raw
(
    timestamp Nullable(String),
    cluster_name Nullable(String),

    requests_per_second Nullable(String),
    requests_per_1min Nullable(String),
    concurrent_users Nullable(String),

    cpu_utilization_pct Nullable(String),
    memory_utilization_pct Nullable(String),
    gpu_utilization_pct Nullable(String),
    gpus_in_use Nullable(String),
    active_pods Nullable(String),

    is_job_churn_spike Nullable(String),
    is_flash_event_spike Nullable(String),
    is_outage_event Nullable(String),
    is_memleak_event Nullable(String),
    memory_leak_active Nullable(String),
    is_overload_event Nullable(String),
    spike_multiplier Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    timestamp, cluster_name,

    requests_per_second, requests_per_1min, concurrent_users,

    cpu_utilization_pct, memory_utilization_pct, gpu_utilization_pct,
    gpus_in_use, active_pods,

    is_job_churn_spike, is_flash_event_spike, is_outage_event,
    is_memleak_event, memory_leak_active, is_overload_event, spike_multiplier,

    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic, _partition, _offset,
    nullIf(_error, '') AS _error, _raw_message
FROM staging.k8s_queue;

CREATE TABLE IF NOT EXISTS staging.k8s_errors
(
    timestamp Nullable(String),
    cluster_name Nullable(String),

    requests_per_second Nullable(String),
    requests_per_1min Nullable(String),
    concurrent_users Nullable(String),

    cpu_utilization_pct Nullable(String),
    memory_utilization_pct Nullable(String),
    gpu_utilization_pct Nullable(String),
    gpus_in_use Nullable(String),
    active_pods Nullable(String),

    is_job_churn_spike Nullable(String),
    is_flash_event_spike Nullable(String),
    is_outage_event Nullable(String),
    is_memleak_event Nullable(String),
    memory_leak_active Nullable(String),
    is_overload_event Nullable(String),
    spike_multiplier Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),

    error_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(raw_record_inserted_at)
ORDER BY (error_reason, raw_record_inserted_at, _partition, _offset);

ALTER TABLE staging.k8s_errors
ADD INDEX IF NOT EXISTS index_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1;

CREATE VIEW IF NOT EXISTS staging.k8s_valid_view
(
    timestamp DateTime('Europe/Moscow'),
    cluster_name String,

    requests_per_second Float64,
    requests_per_1min Int64,
    concurrent_users Int64,

    cpu_utilization_pct Float64,
    memory_utilization_pct Float64,
    gpu_utilization_pct Float64,
    gpus_in_use Int64,
    active_pods Int64,

    is_job_churn_spike Bool,
    is_flash_event_spike Bool,
    is_outage_event Bool,
    is_memleak_event Bool,
    memory_leak_active Bool,
    is_overload_event Bool,
    spike_multiplier Float64,

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
SELECT
    assumeNotNull(toDateTimeOrNull(k8s_raw.timestamp, 'Europe/Moscow')) AS timestamp,
    assumeNotNull(k8s_raw.cluster_name) AS cluster_name,

    ifNull(toFloat64OrNull(k8s_raw.requests_per_second), -1.0) AS requests_per_second,
    assumeNotNull(toInt64OrNull(k8s_raw.requests_per_1min)) AS requests_per_1min,
    assumeNotNull(toInt64OrNull(k8s_raw.concurrent_users)) AS concurrent_users,

    ifNull(toFloat64OrNull(k8s_raw.cpu_utilization_pct), -1.0) AS cpu_utilization_pct,
    ifNull(toFloat64OrNull(k8s_raw.memory_utilization_pct), -1.0) AS memory_utilization_pct,
    ifNull(toFloat64OrNull(k8s_raw.gpu_utilization_pct), -1.0) AS gpu_utilization_pct,
    assumeNotNull(toInt64OrNull(k8s_raw.gpus_in_use)) AS gpus_in_use,
    assumeNotNull(toInt64OrNull(k8s_raw.active_pods)) AS active_pods,

    CAST(lower(assumeNotNull(k8s_raw.is_job_churn_spike)) = 'true' AS Bool) AS is_job_churn_spike,
    CAST(lower(assumeNotNull(k8s_raw.is_flash_event_spike)) = 'true' AS Bool) AS is_flash_event_spike,
    CAST(lower(assumeNotNull(k8s_raw.is_outage_event)) = 'true' AS Bool) AS is_outage_event,
    CAST(lower(assumeNotNull(k8s_raw.is_memleak_event)) = 'true' AS Bool) AS is_memleak_event,
    CAST(lower(assumeNotNull(k8s_raw.memory_leak_active)) = 'true' AS Bool) AS memory_leak_active,
    CAST(lower(assumeNotNull(k8s_raw.is_overload_event)) = 'true' AS Bool) AS is_overload_event,
    ifNull(toFloat64OrNull(k8s_raw.spike_multiplier), -1.0) AS spike_multiplier,

    record_inserted_at AS raw_record_inserted_at
FROM staging.k8s_raw
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
    AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
    AND _error IS NULL
    AND NOT (
        toDateTimeOrNull(k8s_raw.timestamp, 'Europe/Moscow') IS NULL
        OR toString(toDateTimeOrNull(k8s_raw.timestamp, 'Europe/Moscow')) != k8s_raw.timestamp
        OR ifNull(k8s_raw.cluster_name, '') NOT IN ('ecommerce', 'university_portal', 'streaming', 'exam_system', 'genai_inference')
        OR NOT isFinite(ifNull(toFloat64OrNull(k8s_raw.requests_per_second), -1.0))
        OR ifNull(toFloat64OrNull(k8s_raw.requests_per_second), -1.0) < 0
        OR accurateCastOrNull(toInt64OrNull(k8s_raw.requests_per_1min), 'UInt32') IS NULL
        OR accurateCastOrNull(toInt64OrNull(k8s_raw.concurrent_users), 'UInt16') IS NULL
        OR NOT isFinite(ifNull(toFloat64OrNull(k8s_raw.cpu_utilization_pct), -1.0))
        OR ifNull(toFloat64OrNull(k8s_raw.cpu_utilization_pct), -1.0) NOT BETWEEN 0 AND 100
        OR NOT isFinite(ifNull(toFloat64OrNull(k8s_raw.memory_utilization_pct), -1.0))
        OR ifNull(toFloat64OrNull(k8s_raw.memory_utilization_pct), -1.0) NOT BETWEEN 0 AND 100
        OR NOT isFinite(ifNull(toFloat64OrNull(k8s_raw.gpu_utilization_pct), -1.0))
        OR ifNull(toFloat64OrNull(k8s_raw.gpu_utilization_pct), -1.0) NOT BETWEEN 0 AND 100
        OR accurateCastOrNull(toInt64OrNull(k8s_raw.gpus_in_use), 'UInt8') IS NULL
        OR accurateCastOrNull(toInt64OrNull(k8s_raw.active_pods), 'UInt8') IS NULL
        OR accurateCastOrNull(toInt64OrNull(k8s_raw.active_pods), 'UInt8') = 0
        OR ifNull(lower(k8s_raw.is_job_churn_spike), '') NOT IN ('true', 'false')
        OR ifNull(lower(k8s_raw.is_flash_event_spike), '') NOT IN ('true', 'false')
        OR ifNull(lower(k8s_raw.is_outage_event), '') NOT IN ('true', 'false')
        OR ifNull(lower(k8s_raw.is_memleak_event), '') NOT IN ('true', 'false')
        OR ifNull(lower(k8s_raw.memory_leak_active), '') NOT IN ('true', 'false')
        OR ifNull(lower(k8s_raw.is_overload_event), '') NOT IN ('true', 'false')
        OR NOT isFinite(ifNull(toFloat64OrNull(k8s_raw.spike_multiplier), -1.0))
        OR ifNull(toFloat64OrNull(k8s_raw.spike_multiplier), -1.0) <= 0
    );

CREATE VIEW IF NOT EXISTS staging.k8s_errors_view
(
    timestamp Nullable(String),
    cluster_name Nullable(String),

    requests_per_second Nullable(String),
    requests_per_1min Nullable(String),
    concurrent_users Nullable(String),

    cpu_utilization_pct Nullable(String),
    memory_utilization_pct Nullable(String),
    gpu_utilization_pct Nullable(String),
    gpus_in_use Nullable(String),
    active_pods Nullable(String),

    is_job_churn_spike Nullable(String),
    is_flash_event_spike Nullable(String),
    is_outage_event Nullable(String),
    is_memleak_event Nullable(String),
    memory_leak_active Nullable(String),
    is_overload_event Nullable(String),
    spike_multiplier Nullable(String),

    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),

    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,

    _error Nullable(String),
    _raw_message Nullable(String),

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),

    error_reason LowCardinality(String)
)
AS
SELECT
    timestamp,
    cluster_name,

    requests_per_second,
    requests_per_1min,
    concurrent_users,

    cpu_utilization_pct,
    memory_utilization_pct,
    gpu_utilization_pct,
    gpus_in_use,
    active_pods,

    is_job_churn_spike,
    is_flash_event_spike,
    is_outage_event,
    is_memleak_event,
    memory_leak_active,
    is_overload_event,
    spike_multiplier,

    _message_timestamp,

    _topic,
    _partition,
    _offset,

    _error,
    _raw_message,

    record_inserted_at AS raw_record_inserted_at,

    multiIf(
        _error IS NOT NULL, 'kafka_json_parse_error',
        toDateTimeOrNull(timestamp, 'Europe/Moscow') IS NULL
            OR toString(toDateTimeOrNull(timestamp, 'Europe/Moscow')) != timestamp, 'invalid_timestamp',
        ifNull(cluster_name, '') NOT IN ('ecommerce', 'university_portal', 'streaming', 'exam_system', 'genai_inference'), 'invalid_cluster_name',
        NOT isFinite(ifNull(toFloat64OrNull(requests_per_second), -1.0))
            OR ifNull(toFloat64OrNull(requests_per_second), -1.0) < 0, 'invalid_requests_per_second',
        accurateCastOrNull(toInt64OrNull(requests_per_1min), 'UInt32') IS NULL, 'invalid_requests_per_1min',
        accurateCastOrNull(toInt64OrNull(concurrent_users), 'UInt16') IS NULL, 'invalid_concurrent_users',
        NOT isFinite(ifNull(toFloat64OrNull(cpu_utilization_pct), -1.0))
            OR ifNull(toFloat64OrNull(cpu_utilization_pct), -1.0) NOT BETWEEN 0 AND 100, 'invalid_cpu_utilization_pct',
        NOT isFinite(ifNull(toFloat64OrNull(memory_utilization_pct), -1.0))
            OR ifNull(toFloat64OrNull(memory_utilization_pct), -1.0) NOT BETWEEN 0 AND 100, 'invalid_memory_utilization_pct',
        NOT isFinite(ifNull(toFloat64OrNull(gpu_utilization_pct), -1.0))
            OR ifNull(toFloat64OrNull(gpu_utilization_pct), -1.0) NOT BETWEEN 0 AND 100, 'invalid_gpu_utilization_pct',
        accurateCastOrNull(toInt64OrNull(gpus_in_use), 'UInt8') IS NULL, 'invalid_gpus_in_use',
        accurateCastOrNull(toInt64OrNull(active_pods), 'UInt8') IS NULL
            OR accurateCastOrNull(toInt64OrNull(active_pods), 'UInt8') = 0, 'invalid_active_pods',
        ifNull(lower(is_job_churn_spike), '') NOT IN ('true', 'false'), 'invalid_is_job_churn_spike',
        ifNull(lower(is_flash_event_spike), '') NOT IN ('true', 'false'), 'invalid_is_flash_event_spike',
        ifNull(lower(is_outage_event), '') NOT IN ('true', 'false'), 'invalid_is_outage_event',
        ifNull(lower(is_memleak_event), '') NOT IN ('true', 'false'), 'invalid_is_memleak_event',
        ifNull(lower(memory_leak_active), '') NOT IN ('true', 'false'), 'invalid_memory_leak_active',
        ifNull(lower(is_overload_event), '') NOT IN ('true', 'false'), 'invalid_is_overload_event',
        NOT isFinite(ifNull(toFloat64OrNull(spike_multiplier), -1.0))
            OR ifNull(toFloat64OrNull(spike_multiplier), -1.0) <= 0, 'invalid_spike_multiplier',
        ''
    ) AS error_reason
FROM staging.k8s_raw
WHERE record_inserted_at > {inserted_at_start:DateTime64(3, 'Europe/Moscow')}
    AND record_inserted_at <= {inserted_at_end:DateTime64(3, 'Europe/Moscow')}
    AND error_reason != '';

CREATE TABLE IF NOT EXISTS storage.k8s_clean
(
    timestamp DateTime('Europe/Moscow'),
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),

    requests_per_second Float64,
    requests_per_1min UInt32,
    concurrent_users UInt16,

    cpu_utilization_pct Float64,
    memory_utilization_pct Float64,
    gpu_utilization_pct Float64,
    gpus_in_use UInt8,
    active_pods UInt8,

    is_job_churn_spike Bool,
    is_flash_event_spike Bool,
    is_outage_event Bool,
    is_memleak_event Bool,
    memory_leak_active Bool,
    is_overload_event Bool,
    spike_multiplier Float64,

    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (cluster_name, timestamp);

ALTER TABLE storage.k8s_clean
    ADD INDEX IF NOT EXISTS index_raw_record_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1;

ALTER TABLE storage.k8s_clean
    ADD INDEX IF NOT EXISTS index_graphics_processors_in_use gpus_in_use TYPE minmax GRANULARITY 1;

ALTER TABLE storage.k8s_clean
    ADD PROJECTION IF NOT EXISTS projection_by_requests_per_second
(
    SELECT requests_per_second, cluster_name, timestamp, requests_per_1min,
           active_pods, cpu_utilization_pct, gpus_in_use, is_overload_event
    ORDER BY (requests_per_second, cluster_name, timestamp)
);

CREATE TABLE IF NOT EXISTS data_marts.k8s_hourly_mart
(
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),
    hour_start DateTime('Europe/Moscow'),

    samples_state AggregateFunction(count),
    total_requests_state AggregateFunction(sum, UInt32),

    avg_rps_state AggregateFunction(avg, Float64),
    min_rps_state AggregateFunction(min, Float64),
    max_rps_state AggregateFunction(max, Float64),
    p95_rps_state AggregateFunction(quantileTDigest(0.95), Float64),
    avg_active_pods_state AggregateFunction(avg, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(hour_start)
ORDER BY (cluster_name, hour_start);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_k8s_hourly_mart TO data_marts.k8s_hourly_mart
(
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),
    hour_start DateTime('Europe/Moscow'),

    samples_state AggregateFunction(count),
    total_requests_state AggregateFunction(sum, UInt32),

    avg_rps_state AggregateFunction(avg, Float64),
    min_rps_state AggregateFunction(min, Float64),
    max_rps_state AggregateFunction(max, Float64),
    p95_rps_state AggregateFunction(quantileTDigest(0.95), Float64),
    avg_active_pods_state AggregateFunction(avg, UInt8)
)
AS
SELECT
    cluster_name,
    toStartOfHour(timestamp) AS hour_start,

    countState() AS samples_state,
    sumState(requests_per_1min) AS total_requests_state,

    avgState(requests_per_second) AS avg_rps_state,
    minState(requests_per_second) AS min_rps_state,
    maxState(requests_per_second) AS max_rps_state,
    quantileTDigestState(0.95)(requests_per_second) AS p95_rps_state,
    avgState(active_pods) AS avg_active_pods_state
FROM storage.k8s_clean
GROUP BY cluster_name, hour_start;

CREATE VIEW IF NOT EXISTS data_marts.k8s_hourly_view
(
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),
    hour_start DateTime('Europe/Moscow'),

    samples UInt64,
    total_requests UInt64,

    avg_rps Float64,
    min_rps Float64,
    max_rps Float64,
    p95_rps Float64,
    avg_active_pods Float64
)
AS
SELECT
    cluster_name,
    hour_start,

    countMerge(samples_state) AS samples,
    sumMerge(total_requests_state) AS total_requests,

    avgMerge(avg_rps_state) AS avg_rps,
    minMerge(min_rps_state) AS min_rps,
    maxMerge(max_rps_state) AS max_rps,
    toFloat64(quantileTDigestMerge(0.95)(p95_rps_state)) AS p95_rps,
    avgMerge(avg_active_pods_state) AS avg_active_pods
FROM data_marts.k8s_hourly_mart
GROUP BY cluster_name, hour_start;

CREATE TABLE IF NOT EXISTS data_marts.k8s_daily_resources_mart
(
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),
    event_day Date,

    samples_state AggregateFunction(count),
    total_requests_state AggregateFunction(sum, UInt32),

    overload_minutes_state AggregateFunction(sum, UInt8),
    outage_minutes_state AggregateFunction(sum, UInt8),
    job_churn_spike_minutes_state AggregateFunction(sum, UInt8),
    flash_event_spike_minutes_state AggregateFunction(sum, UInt8),
    memory_leak_event_minutes_state AggregateFunction(sum, UInt8),
    memory_leak_active_minutes_state AggregateFunction(sum, UInt8),

    avg_cpu_pct_state AggregateFunction(avg, Float64),
    min_cpu_pct_state AggregateFunction(min, Float64),
    max_cpu_pct_state AggregateFunction(max, Float64),
    p95_cpu_pct_state AggregateFunction(quantileTDigest(0.95), Float64),

    avg_cpu_during_overload_pct_state AggregateFunction(avgIf, Float64, UInt8),
    avg_cpu_without_overload_pct_state AggregateFunction(avgIf, Float64, UInt8),

    avg_memory_pct_state AggregateFunction(avg, Float64),
    avg_gpu_pct_state AggregateFunction(avg, Float64),
    avg_active_pods_state AggregateFunction(avg, UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(event_day)
ORDER BY (cluster_name, event_day);

CREATE MATERIALIZED VIEW IF NOT EXISTS data_marts.mv_k8s_daily_resources_mart TO data_marts.k8s_daily_resources_mart
(
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),
    event_day Date,

    samples_state AggregateFunction(count),
    total_requests_state AggregateFunction(sum, UInt32),

    overload_minutes_state AggregateFunction(sum, UInt8),
    outage_minutes_state AggregateFunction(sum, UInt8),
    job_churn_spike_minutes_state AggregateFunction(sum, UInt8),
    flash_event_spike_minutes_state AggregateFunction(sum, UInt8),
    memory_leak_event_minutes_state AggregateFunction(sum, UInt8),
    memory_leak_active_minutes_state AggregateFunction(sum, UInt8),

    avg_cpu_pct_state AggregateFunction(avg, Float64),
    min_cpu_pct_state AggregateFunction(min, Float64),
    max_cpu_pct_state AggregateFunction(max, Float64),
    p95_cpu_pct_state AggregateFunction(quantileTDigest(0.95), Float64),

    avg_cpu_during_overload_pct_state AggregateFunction(avgIf, Float64, UInt8),
    avg_cpu_without_overload_pct_state AggregateFunction(avgIf, Float64, UInt8),

    avg_memory_pct_state AggregateFunction(avg, Float64),
    avg_gpu_pct_state AggregateFunction(avg, Float64),
    avg_active_pods_state AggregateFunction(avg, UInt8)
)
AS
SELECT
    cluster_name,
    toDate(timestamp) AS event_day,

    countState() AS samples_state,
    sumState(requests_per_1min) AS total_requests_state,

    sumState(toUInt8(is_overload_event)) AS overload_minutes_state,
    sumState(toUInt8(is_outage_event)) AS outage_minutes_state,
    sumState(toUInt8(is_job_churn_spike)) AS job_churn_spike_minutes_state,
    sumState(toUInt8(is_flash_event_spike)) AS flash_event_spike_minutes_state,
    sumState(toUInt8(is_memleak_event)) AS memory_leak_event_minutes_state,
    sumState(toUInt8(memory_leak_active)) AS memory_leak_active_minutes_state,

    avgState(cpu_utilization_pct) AS avg_cpu_pct_state,
    minState(cpu_utilization_pct) AS min_cpu_pct_state,
    maxState(cpu_utilization_pct) AS max_cpu_pct_state,
    quantileTDigestState(0.95)(cpu_utilization_pct) AS p95_cpu_pct_state,

    avgIfState(cpu_utilization_pct, toUInt8(is_overload_event)) AS avg_cpu_during_overload_pct_state,
    avgIfState(cpu_utilization_pct, toUInt8(NOT is_overload_event)) AS avg_cpu_without_overload_pct_state,

    avgState(memory_utilization_pct) AS avg_memory_pct_state,
    avgState(gpu_utilization_pct) AS avg_gpu_pct_state,
    avgState(active_pods) AS avg_active_pods_state
FROM storage.k8s_clean
GROUP BY cluster_name, event_day;

CREATE VIEW IF NOT EXISTS data_marts.k8s_daily_resources_view
(
    cluster_name Enum8('ecommerce' = 1, 'university_portal' = 2, 'streaming' = 3, 'exam_system' = 4, 'genai_inference' = 5),
    event_day Date,

    samples UInt64,
    total_requests UInt64,

    overload_minutes UInt64,
    outage_minutes UInt64,
    job_churn_spike_minutes UInt64,
    flash_event_spike_minutes UInt64,
    memory_leak_event_minutes UInt64,
    memory_leak_active_minutes UInt64,

    overload_pct Float64,
    availability_pct Float64,

    avg_cpu_pct Float64,
    min_cpu_pct Float64,
    max_cpu_pct Float64,
    p95_cpu_pct Float64,

    avg_cpu_during_overload_pct Nullable(Float64),
    avg_cpu_without_overload_pct Nullable(Float64),

    avg_memory_pct Float64,
    avg_gpu_pct Float64,
    avg_active_pods Float64
)
AS
SELECT
    cluster_name,
    event_day,

    countMerge(samples_state) AS samples,
    sumMerge(total_requests_state) AS total_requests,

    sumMerge(overload_minutes_state) AS overload_minutes,
    sumMerge(outage_minutes_state) AS outage_minutes,
    sumMerge(job_churn_spike_minutes_state) AS job_churn_spike_minutes,
    sumMerge(flash_event_spike_minutes_state) AS flash_event_spike_minutes,
    sumMerge(memory_leak_event_minutes_state) AS memory_leak_event_minutes,
    sumMerge(memory_leak_active_minutes_state) AS memory_leak_active_minutes,

    100.0 * overload_minutes / samples AS overload_pct,
    100.0 * (samples - outage_minutes) / samples AS availability_pct,

    avgMerge(avg_cpu_pct_state) AS avg_cpu_pct,
    minMerge(min_cpu_pct_state) AS min_cpu_pct,
    maxMerge(max_cpu_pct_state) AS max_cpu_pct,
    toFloat64(quantileTDigestMerge(0.95)(p95_cpu_pct_state)) AS p95_cpu_pct,

    if(overload_minutes = 0, NULL, avgIfMerge(avg_cpu_during_overload_pct_state)) AS avg_cpu_during_overload_pct,
    if(overload_minutes = samples, NULL, avgIfMerge(avg_cpu_without_overload_pct_state)) AS avg_cpu_without_overload_pct,

    avgMerge(avg_memory_pct_state) AS avg_memory_pct,
    avgMerge(avg_gpu_pct_state) AS avg_gpu_pct,
    avgMerge(avg_active_pods_state) AS avg_active_pods
FROM data_marts.k8s_daily_resources_mart
GROUP BY cluster_name, event_day;
