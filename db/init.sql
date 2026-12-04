CREATE TABLE IF NOT EXISTS consumer_systems (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    system_code VARCHAR(100) NOT NULL UNIQUE,
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS parameter_structures (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    script_code VARCHAR(100) NOT NULL UNIQUE,
    description TEXT,
    parameter_regexes_json TEXT,
    default_parameters_json TEXT,
    auto_run_interval_minutes INTEGER,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS registered_agents (
    id BIGSERIAL PRIMARY KEY,
    system_id BIGINT NOT NULL REFERENCES consumer_systems(id) ON DELETE RESTRICT,
    fqdn VARCHAR(255) NOT NULL,
    version VARCHAR(64) NOT NULL,
    config_json TEXT,
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
    last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS incidents (
    id BIGSERIAL PRIMARY KEY,
    outer_id VARCHAR(128) UNIQUE,
    source_fqdn VARCHAR(255),
    system_id BIGINT NOT NULL REFERENCES consumer_systems(id) ON DELETE RESTRICT,
    system_code VARCHAR(100) NOT NULL,
    source_type VARCHAR(32) NOT NULL,
    script_code VARCHAR(100),
    description TEXT,
    parameters_json TEXT,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS composite_script_runs (
    id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL UNIQUE,
    incident_id BIGINT NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    script_code VARCHAR(100) NOT NULL,
    action VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL,
    error_reason TEXT,
    diagnostic_report_ref VARCHAR(512),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS composite_script_run_steps (
    id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL REFERENCES composite_script_runs(run_id) ON DELETE CASCADE,
    step_code VARCHAR(128) NOT NULL,
    step_order INTEGER NOT NULL,
    status VARCHAR(32) NOT NULL,
    skip_reason TEXT,
    error_details TEXT,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_run_step_order UNIQUE (run_id, step_order)
);

CREATE TABLE IF NOT EXISTS diagnostic_files_meta (
    id BIGSERIAL PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL,
    incident_id VARCHAR(128),
    file_name VARCHAR(255) NOT NULL,
    s3_bucket VARCHAR(128) NOT NULL,
    s3_object_key VARCHAR(512) NOT NULL,
    file_size_bytes BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW()
);
