"""Catalog schema.

Every table here answers a question that would otherwise need log archaeology:
what ran, which source was tried, what a gate said, which bytes a partition came
from, and what the reader was allowed to see at a point in time.
"""

CATALOG_DDL = """
CREATE TABLE IF NOT EXISTS dataset_contracts (
    name VARCHAR PRIMARY KEY,
    version VARCHAR NOT NULL,
    contract_json JSON NOT NULL,
    registered_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS source_endpoints (
    source_id VARCHAR PRIMARY KEY,
    provider_family VARCHAR,
    upstream VARCHAR,
    endpoint VARCHAR,
    metadata_json JSON,
    registered_at TIMESTAMP DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS provider_bindings (
    source_id VARCHAR,
    dataset VARCHAR,
    role VARCHAR,
    priority INTEGER,
    binding_json JSON,
    PRIMARY KEY (source_id, dataset)
);

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id VARCHAR PRIMARY KEY,
    status VARCHAR,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    metadata_json JSON
);

CREATE TABLE IF NOT EXISTS ingestion_tasks (
    task_id VARCHAR PRIMARY KEY,
    run_id VARCHAR,
    dataset VARCHAR,
    status VARCHAR,
    checkpoint_json JSON,
    error_json JSON
);

CREATE TABLE IF NOT EXISTS source_attempts (
    attempt_id VARCHAR PRIMARY KEY,
    task_id VARCHAR,
    source_id VARCHAR,
    status VARCHAR,
    started_at TIMESTAMP,
    finished_at TIMESTAMP,
    metadata_json JSON
);

CREATE TABLE IF NOT EXISTS raw_artifacts (
    artifact_id VARCHAR PRIMARY KEY,
    request_id VARCHAR,
    attempt_id VARCHAR,
    source_id VARCHAR,
    dataset VARCHAR,
    path VARCHAR,
    sha256 VARCHAR,
    row_count BIGINT,
    byte_size BIGINT,
    schema_fingerprint VARCHAR,
    observed_at TIMESTAMP,
    manifest_json JSON,
    disputed BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS canonical_versions (
    version_id VARCHAR,
    dataset VARCHAR,
    partition_value VARCHAR,
    path VARCHAR,
    checksum VARCHAR,
    materialization_id VARCHAR,
    contract_version VARCHAR,
    created_at TIMESTAMP,
    metadata_json JSON,
    PRIMARY KEY (dataset, partition_value, version_id)
);

CREATE TABLE IF NOT EXISTS canonical_partitions (
    dataset VARCHAR,
    partition_value VARCHAR,
    version_id VARCHAR,
    active BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (dataset, partition_value, version_id)
);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id VARCHAR PRIMARY KEY,
    created_at TIMESTAMP,
    status VARCHAR,
    metadata_json JSON
);

CREATE TABLE IF NOT EXISTS snapshot_partitions (
    snapshot_id VARCHAR,
    dataset VARCHAR,
    partition_value VARCHAR,
    version_id VARCHAR,
    path VARCHAR,
    PRIMARY KEY (snapshot_id, dataset, partition_value)
);

CREATE TABLE IF NOT EXISTS quality_results (
    quality_id VARCHAR PRIMARY KEY,
    run_id VARCHAR,
    dataset VARCHAR,
    partition_value VARCHAR,
    layer VARCHAR,
    status VARCHAR,
    metrics_json JSON,
    created_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS conflicts (
    conflict_id VARCHAR PRIMARY KEY,
    dataset VARCHAR,
    partition_value VARCHAR,
    primary_key_json JSON,
    fields_json JSON,
    created_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS retention_refs (
    artifact_id VARCHAR,
    ref_type VARCHAR,
    ref_id VARCHAR,
    pinned BOOLEAN DEFAULT TRUE,
    PRIMARY KEY (artifact_id, ref_type, ref_id)
);

CREATE TABLE IF NOT EXISTS current_snapshot (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE,
    snapshot_id VARCHAR,
    updated_at TIMESTAMP
);
"""

__all__ = ["CATALOG_DDL"]
