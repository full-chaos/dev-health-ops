-- SigNoz logs_v2 (signoz-otel-collector v0.144.19, cmd/signozschemamigrator/schema_migrator/squashed_logs_migrations.go,
-- MigrationID 16 logs_v2 and 17 distributed_logs_v2): the columns, PARTITION BY, ORDER BY and TTL as written there.
CREATE TABLE signoz_logs.logs_v2
(
    ts_bucket_start UInt64 CODEC(DoubleDelta, LZ4),
    resource_fingerprint String CODEC(ZSTD(1)),
    timestamp UInt64 CODEC(DoubleDelta, LZ4),
    observed_timestamp UInt64 CODEC(DoubleDelta, LZ4),
    id String CODEC(ZSTD(1)),
    trace_id String CODEC(ZSTD(1)),
    span_id String CODEC(ZSTD(1)),
    trace_flags UInt32,
    severity_text LowCardinality(String) CODEC(ZSTD(1)),
    severity_number UInt8,
    body String CODEC(ZSTD(2)),
    attributes_string Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    attributes_number Map(LowCardinality(String), Float64) CODEC(ZSTD(1)),
    attributes_bool Map(LowCardinality(String), Bool) CODEC(ZSTD(1)),
    resources_string Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    scope_name String CODEC(ZSTD(1)),
    scope_version String CODEC(ZSTD(1)),
    scope_string Map(LowCardinality(String), String) CODEC(ZSTD(1))
)
ENGINE = MergeTree
PARTITION BY toDate(timestamp / 1000000000)
ORDER BY (ts_bucket_start, resource_fingerprint, severity_text, timestamp, id)
TTL toDateTime(timestamp / 1000000000) + toIntervalSecond(1296000)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1;
CREATE TABLE signoz_logs.distributed_logs_v2 AS signoz_logs.logs_v2
ENGINE = Distributed('cluster', 'signoz_logs', 'logs_v2', cityHash64(id));
-- resource column: MigrationID 1004 (logs_migrations.go:202-222, v0.144.19) adds it to logs_v2 and distributed_logs_v2 as
-- JSONColumnType{MaxDynamicPaths: 100}, Codec ZSTD(1); type text = JSONColumnType.String() (schema_migrator/column.go:134) = JSON(max_dynamic_paths=100).
ALTER TABLE signoz_logs.logs_v2 ADD COLUMN IF NOT EXISTS resource JSON(max_dynamic_paths=100) CODEC(ZSTD(1));
ALTER TABLE signoz_logs.distributed_logs_v2 ADD COLUMN IF NOT EXISTS resource JSON(max_dynamic_paths=100) CODEC(ZSTD(1));
