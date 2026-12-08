-- ADR-018 M-b：外部參考名單（SQLite 版）。
--
-- 四張表的用途、為什麼沒有 FK 指向 entities、active 的語意，見 postgres 版 0023 的檔頭，語意相同。
-- UUID／時間欄位走 TEXT（小寫連字號 UUID、RFC3339），布林走 INTEGER 0／1，與既有 sqlite migration 同一套慣例。
-- name／source_sha256 的格式 CHECK 在 SQLite 沒有 regex，改用 GLOB；格式仍由 storage_core 的
-- validate_reference_import 先擋一次，這裡是後盾。

CREATE TABLE reference_lists (
    id              TEXT PRIMARY KEY,
    name            TEXT NOT NULL UNIQUE,
    source_url      TEXT NOT NULL CHECK (length(source_url) BETWEEN 1 AND 2048),
    license         TEXT NOT NULL CHECK (length(license) BETWEEN 1 AND 1024),
    attribution     TEXT NOT NULL CHECK (length(attribution) BETWEEN 1 AND 8192),
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    -- 小寫英數字與連字號、首字不是連字號、1–64 字元。
    CONSTRAINT reference_lists_name_format CHECK (
        length(name) BETWEEN 1 AND 64
        AND name NOT GLOB '*[^a-z0-9-]*'
        AND substr(name, 1, 1) <> '-'
    )
);

CREATE TABLE reference_list_versions (
    id              TEXT PRIMARY KEY,
    list_id         TEXT NOT NULL REFERENCES reference_lists (id),
    version         TEXT NOT NULL CHECK (length(version) BETWEEN 1 AND 64),
    fetched_at      TEXT NOT NULL,
    source_sha256   TEXT NOT NULL CHECK (
        length(source_sha256) = 64 AND source_sha256 NOT GLOB '*[^0-9a-f]*'
    ),
    key_normalizer  TEXT NOT NULL CHECK (length(key_normalizer) BETWEEN 1 AND 128),
    entry_count     INTEGER NOT NULL CHECK (entry_count >= 0),
    alias_count     INTEGER NOT NULL CHECK (alias_count >= 0),
    aliases_truncated INTEGER NOT NULL CHECK (aliases_truncated >= 0),
    active          INTEGER NOT NULL CHECK (active IN (0, 1)),
    imported_at     TEXT NOT NULL,
    imported_by     TEXT NOT NULL CHECK (length(imported_by) BETWEEN 1 AND 256),
    CONSTRAINT reference_list_versions_label_unique UNIQUE (list_id, version),
    CONSTRAINT reference_list_versions_sha_unique UNIQUE (list_id, source_sha256)
);

-- 同一 list 同時最多一個 active（SQLite 3.8+ 支援 partial index）。
CREATE UNIQUE INDEX reference_list_versions_one_active
    ON reference_list_versions (list_id) WHERE active = 1;

CREATE TABLE reference_list_entries (
    id              TEXT PRIMARY KEY,
    version_id      TEXT NOT NULL REFERENCES reference_list_versions (id) ON DELETE CASCADE,
    external_id     TEXT NOT NULL CHECK (length(external_id) BETWEEN 1 AND 128),
    entity_type     TEXT NOT NULL CHECK (length(entity_type) BETWEEN 1 AND 64),
    canonical_name  TEXT NOT NULL CHECK (length(canonical_name) BETWEEN 1 AND 512),
    CONSTRAINT reference_list_entries_external_unique UNIQUE (version_id, external_id)
);

CREATE TABLE reference_list_aliases (
    entry_id        TEXT NOT NULL REFERENCES reference_list_entries (id) ON DELETE CASCADE,
    alias           TEXT NOT NULL CHECK (length(alias) BETWEEN 1 AND 512),
    lang            TEXT CHECK (lang IS NULL OR length(lang) BETWEEN 1 AND 35),
    normalized_key  TEXT NOT NULL CHECK (length(normalized_key) BETWEEN 1 AND 512),
    PRIMARY KEY (entry_id, normalized_key)
);

CREATE INDEX idx_reference_list_aliases_key ON reference_list_aliases (normalized_key);
