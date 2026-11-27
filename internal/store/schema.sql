CREATE TABLE IF NOT EXISTS jobs (
    id              TEXT PRIMARY KEY,
    src_profile     TEXT NOT NULL,
    src_provider    TEXT NOT NULL,
    src_root_id     TEXT NOT NULL,
    src_drive_id    TEXT NOT NULL DEFAULT '',
    dst_profile     TEXT NOT NULL,
    dst_provider    TEXT NOT NULL,
    dst_root_id     TEXT NOT NULL,
    dst_drive_id    TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL,
    export_gdocs    INTEGER NOT NULL DEFAULT 0,
    overwrite       INTEGER NOT NULL DEFAULT 0,
    total_files     INTEGER NOT NULL DEFAULT 0,
    done_files      INTEGER NOT NULL DEFAULT 0,
    total_bytes     INTEGER NOT NULL DEFAULT 0,
    done_bytes      INTEGER NOT NULL DEFAULT 0,
    created_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS folders (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id          TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    source_id       TEXT NOT NULL,
    source_parent   TEXT NOT NULL,
    dest_id         TEXT NOT NULL,
    dest_parent     TEXT NOT NULL,
    name            TEXT NOT NULL,
    UNIQUE(job_id, source_id)
);

CREATE TABLE IF NOT EXISTS files (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id          TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    source_id       TEXT NOT NULL,
    dest_parent_id  TEXT NOT NULL,
    name            TEXT NOT NULL,
    mime_type       TEXT NOT NULL,
    size            INTEGER NOT NULL,
    checksum        TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL,
    upload_uri      TEXT NOT NULL DEFAULT '',
    uploaded_bytes  INTEGER NOT NULL DEFAULT 0,
    retry_count     INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT NOT NULL DEFAULT '',
    updated_at      DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(job_id, source_id)
);

CREATE INDEX IF NOT EXISTS idx_files_job_status ON files(job_id, status, size);
