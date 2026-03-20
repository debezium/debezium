-- Tables with unique keys exceeding the BTREE index length limit.
-- MariaDB automatically creates a HASH index (INDEX_TYPE = 'HASH' in INFORMATION_SCHEMA.STATISTICS)
-- and appends a hidden DB_ROW_HASH_* BIGINT column to binlog row events.
-- Used to verify dbz#1395 (and duplicate issues dbz#1240, dbz#1284).

CREATE TABLE dbz1395_long_unique (
    id VARCHAR(255) NOT NULL PRIMARY KEY,
    token VARCHAR(1536) NOT NULL,
    UNIQUE KEY token_unique_key (token)
) DEFAULT CHARSET = utf8mb4;

CREATE TABLE dbz1395_generated_unique (
    id INT NOT NULL PRIMARY KEY,
    text_val VARCHAR(1000),
    v_col VARCHAR(1000) GENERATED ALWAYS AS (UPPER(text_val)) VIRTUAL,
    UNIQUE KEY (v_col)
) DEFAULT CHARSET = utf8mb4;
