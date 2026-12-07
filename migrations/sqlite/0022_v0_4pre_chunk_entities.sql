-- 階段 5 D9 M1（ADR-016 D9）：段落 ↔ 實體對應與實體共現（SQLite 版）。
--
-- UUID／時間欄位走 TEXT，與既有 sqlite migration 同一套慣例。UUID 一律存小寫連字號字串，
-- 這樣 entity_a < entity_b 的字典序與 PostgreSQL uuid 的位元組序一致
-- （storage_core::cooccurrence 有單元測試釘住）。
-- 四張表的用途、「chunk_id 為什麼不設 FK」「為什麼刪文件前要先 clear_document_mapping」、
-- entity FK 的取捨，見 postgres 版 0022 的檔頭，語意相同。

CREATE TABLE chunk_entities (
    -- 不設 FK 到 document_chunks：重切段落時 CASCADE 會靜默刪列讓計數漂移，孤兒由對帳回報。
    chunk_id        TEXT NOT NULL,
    document_id     TEXT NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    entity_id       TEXT NOT NULL REFERENCES entities (id),
    source          TEXT NOT NULL CHECK (source IN ('extraction', 'gazetteer')),
    mention_count   INTEGER NOT NULL CHECK (mention_count >= 1),
    first_char      INTEGER NOT NULL CHECK (first_char >= 0),
    PRIMARY KEY (chunk_id, entity_id, source)
);

CREATE INDEX idx_chunk_entities_entity ON chunk_entities (entity_id);
CREATE INDEX idx_chunk_entities_document ON chunk_entities (document_id);

CREATE TABLE chunk_entity_pairs (
    document_id     TEXT NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    entity_a        TEXT NOT NULL REFERENCES entities (id),
    entity_b        TEXT NOT NULL REFERENCES entities (id),
    CONSTRAINT chunk_entity_pairs_ordered CHECK (entity_a < entity_b),
    PRIMARY KEY (document_id, entity_a, entity_b)
);

CREATE INDEX idx_chunk_entity_pairs_pair ON chunk_entity_pairs (entity_a, entity_b);

CREATE TABLE entity_cooccurrences (
    entity_a        TEXT NOT NULL REFERENCES entities (id),
    entity_b        TEXT NOT NULL REFERENCES entities (id),
    document_count  INTEGER NOT NULL CHECK (document_count >= 1),
    first_seen      TEXT NOT NULL,
    last_seen       TEXT NOT NULL,
    -- SQLite 的表層 constraint 必須排在所有欄位之後（PG 允許穿插）。
    CONSTRAINT entity_cooccurrences_ordered CHECK (entity_a < entity_b),
    PRIMARY KEY (entity_a, entity_b)
);

CREATE INDEX idx_entity_cooccurrences_b ON entity_cooccurrences (entity_b);

CREATE TABLE chunk_entity_state (
    document_id             TEXT PRIMARY KEY REFERENCES documents (id) ON DELETE CASCADE,
    chunk_strategy          TEXT NOT NULL,
    -- ≥ 0：文件沒有段落時寫入策略 '' 版本 0（見 postgres 版）。
    chunk_strategy_version  INTEGER NOT NULL CHECK (chunk_strategy_version >= 0),
    chunk_ids_hash          TEXT NOT NULL,
    extractor_version       TEXT NOT NULL,
    mapper_version          INTEGER NOT NULL CHECK (mapper_version >= 0),
    skipped_chunks          INTEGER NOT NULL CHECK (skipped_chunks >= 0),
    mapped_at               TEXT NOT NULL
);
