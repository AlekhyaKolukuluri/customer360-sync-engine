CREATE TABLE IF NOT EXISTS customers (
    customer_id      INTEGER PRIMARY KEY,
    first_name       VARCHAR(100) NOT NULL,
    last_name        VARCHAR(100) NOT NULL,
    email            VARCHAR(255) NOT NULL,
    phone            VARCHAR(30),
    city             VARCHAR(100),
    tier             VARCHAR(20) NOT NULL DEFAULT 'standard',
    updated_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS customer_cdc_log (
    event_id         BIGSERIAL PRIMARY KEY,
    customer_id      INTEGER NOT NULL,
    operation        VARCHAR(10) NOT NULL CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE')),
    event_timestamp  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    first_name       VARCHAR(100),
    last_name        VARCHAR(100),
    email            VARCHAR(255),
    phone            VARCHAR(30),
    city             VARCHAR(100),
    tier             VARCHAR(20),
    processed_at     TIMESTAMP
);

CREATE INDEX idx_cdc_unprocessed ON customer_cdc_log (processed_at) WHERE processed_at IS NULL;
