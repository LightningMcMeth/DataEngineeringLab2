CREATE TABLE IF NOT EXISTS support_call_enriched (
    call_id INTEGER PRIMARY KEY,
    employee_id INTEGER NOT NULL,
    full_name VARCHAR NOT NULL,
    team VARCHAR NOT NULL,
    role VARCHAR NOT NULL,
    hire_date DATE NOT NULL,
    call_time TIMESTAMP NOT NULL,
    phone VARCHAR NOT NULL,
    direction VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    duration_sec INTEGER NOT NULL,
    short_description VARCHAR NOT NULL,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS pipeline_metadata (
    pipeline_name VARCHAR PRIMARY KEY,
    last_loaded_call_time TIMESTAMP
);

INSERT INTO pipeline_metadata (pipeline_name, last_loaded_call_time)
SELECT 'support_call_enrichment', TIMESTAMP '1970-01-01 00:00:00'
WHERE NOT EXISTS (
SELECT 1
FROM pipeline_metadata
WHERE pipeline_name = 'support_call_enrichment');