CREATE TABLE IF NOT EXISTS tables (
    name TEXT PRIMARY KEY NOT NULL,
    location TEXT NOT NULL,
    format TEXT NOT NULL,
    schema_json TEXT NOT NULL,
    partition_columns TEXT NOT NULL DEFAULT '[]',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_tables_format ON tables(format);
CREATE INDEX IF NOT EXISTS idx_tables_created_at ON tables(created_at);