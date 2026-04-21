-- V1__init.sql  –  Initial schema for image-service
-- MariaDB / MySQL compatible DDL

CREATE TABLE IF NOT EXISTS originals (
    -- Deterministic UUID derived from (fileName, contextAttribute).
    -- Stored as BINARY(16) for storage efficiency; application layer reads/writes as java.util.UUID.
                                         id               BINARY(16)   NOT NULL,
    file_name        VARCHAR(512) NOT NULL,
    context_attribute VARCHAR(255) NOT NULL,
    -- S3 key inside the "originals" bucket  (e.g. "<uuid>/<filename>")
    s3_key           VARCHAR(1024) NOT NULL,
    status           VARCHAR(32)  NOT NULL COMMENT 'INGESTING | INGESTED | ERROR',
    ingested_at      DATETIME(3)  NOT NULL,
    CONSTRAINT pk_originals PRIMARY KEY (id),
    -- Business-unique: the combination of file name + context produces the same UUID,
    -- but an explicit unique index makes that visible at the DB level.
    CONSTRAINT uq_originals_file_context UNIQUE (file_name, context_attribute)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS previews (
                                        id          BINARY(16)    NOT NULL,
    original_id BINARY(16)    NOT NULL,
    width       INT           NOT NULL,
    height      INT           NOT NULL,
    s3_key      VARCHAR(1024) NOT NULL,
    status      VARCHAR(32)   NOT NULL COMMENT 'PENDING | PROCESSING | DONE | ERROR',
    created_at  DATETIME(3)   NOT NULL,
    CONSTRAINT pk_previews PRIMARY KEY (id),
    -- One preview record per (original, size) combination.
    CONSTRAINT uq_previews_original_size UNIQUE (original_id, width, height),
    CONSTRAINT fk_previews_original FOREIGN KEY (original_id)
    REFERENCES originals (id) ON DELETE CASCADE
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX IF NOT EXISTS idx_previews_original ON previews (original_id);