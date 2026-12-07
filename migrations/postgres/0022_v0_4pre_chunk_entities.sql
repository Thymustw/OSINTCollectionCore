-- 階段 5 D9 M1（ADR-016 D9）：段落 ↔ 實體對應與實體共現。
--
-- 四張表，全部是衍生資料（可由 extraction／gazetteer 結果與段落全量重算），
-- 寫入者只有 storage_core::ChunkEntityStore（postgres adapter 的 replace_document_mapping／
-- clear_document_mapping），語意見 crates/storage-core/src/cooccurrence.rs。
--
-- chunk_entities       哪個段落提到哪個實體、幾次、第一次出現在哪（canonical 對應）。
-- chunk_entity_pairs   每份文件「貢獻了哪些配對」的集合。replace_document_mapping 靠它讀出
--                      舊集合，跟新集合做差集，才知道 entity_cooccurrences 要對哪些配對 ±1。
--                      沒有它就只能從 chunk_entities 重推舊配對——但配對規則（衍生配對排除、
--                      單段超過 K 跳過）在呼叫端的純函式庫裡、而且會改版，重推的結果不保證
--                      等於當初加上去的那一組，計數就會漂移。
-- entity_cooccurrences 兩個實體在幾份文件的同一段裡一起出現（document_count，D9-4 的權重）。
--                      彙總值；歸零的列刪掉，不留 0。
-- chunk_entity_state   每份文件的對應是用哪一版段落／抽取／mapper 算的，給對帳判斷是否過時。
--
-- ⚠️ chunk_entities.chunk_id 刻意**不設** FK 到 document_chunks：
--   重切段落時 replace_document_chunks 會整批刪掉舊段落。若有 FK ON DELETE CASCADE，
--   chunk_entities 會被靜默刪掉，但 chunk_entity_pairs 與 entity_cooccurrences 的計數
--   不會跟著減——計數就此漂移，而且沒有任何錯誤。若是 FK 不帶 CASCADE，則重切段落會直接失敗，
--   把段落切分卡死在共現對應上。兩種都不要：讓舊對應留著（指向已不存在的段落＝孤兒），
--   由 cooccurrence_stats().orphan_chunk_entities 對帳回報，下一次 replace_document_mapping
--   整份取代時自然清掉。
--
-- ⚠️ 刪文件前要先呼叫 clear_document_mapping：
--   document_id 的 FK 是 ON DELETE CASCADE，所以刪文件會帶走 chunk_entities／
--   chunk_entity_pairs／chunk_entity_state，但 entity_cooccurrences 是跨文件彙總、
--   沒有 document_id 可以 CASCADE，它的 document_count **不會**跟著減。
--   先 clear（計數照規則 −1、歸零刪列）再刪文件，計數才對。conformance 用斷言把
--   「CASCADE 不減計數」這個行為寫死（assert_chunk_entity_store）。
--
-- entity FK：chunk_entities.entity_id、chunk_entity_pairs／entity_cooccurrences 的 entity_a／b
-- 都 REFERENCES entities (id)、**不帶** CASCADE。照的是同樣指向 entities 的
-- entity_extractions（0001）與同為無向實體配對的 resolution_candidates（0007）的慣例；
-- relationships 沒有 FK 是因為它的兩端是多型 object_id，不是只指向 entities，不適用這裡。
-- entities 在正式流程不刪列（merge 只寫 merged_into，見 0008），所以 FK 不會擋到正常操作；
-- 有人真的要刪實體時會被 FK 擋下，而不是留下指向不存在實體的配對讓投影畫出幽靈邊。

CREATE TABLE chunk_entities (
    -- 不設 FK，理由見檔頭。
    chunk_id        UUID NOT NULL,
    document_id     UUID NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    entity_id       UUID NOT NULL REFERENCES entities (id),
    source          TEXT NOT NULL CHECK (source IN ('extraction', 'gazetteer')),
    mention_count   INTEGER NOT NULL CHECK (mention_count >= 1),
    -- 串接文字的字元 offset（不是段內 offset），同 document_chunks.start_char。
    first_char      INTEGER NOT NULL CHECK (first_char >= 0),
    PRIMARY KEY (chunk_id, entity_id, source)
);

-- 「這個實體出現在哪些段落」（M3 檢索、合併實體時重算）。
CREATE INDEX idx_chunk_entities_entity ON chunk_entities (entity_id);
-- replace／clear／list 都以 document_id 為範圍。
CREATE INDEX idx_chunk_entities_document ON chunk_entities (document_id);

CREATE TABLE chunk_entity_pairs (
    document_id     UUID NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    entity_a        UUID NOT NULL REFERENCES entities (id),
    entity_b        UUID NOT NULL REFERENCES entities (id),
    -- 無向配對只存一種方向（storage_core::EntityPair 保證 a < b）。
    CONSTRAINT chunk_entity_pairs_ordered CHECK (entity_a < entity_b),
    PRIMARY KEY (document_id, entity_a, entity_b)
);

-- 「哪些文件貢獻了這一對」（對帳、全量重算 document_count）。
CREATE INDEX idx_chunk_entity_pairs_pair ON chunk_entity_pairs (entity_a, entity_b);

CREATE TABLE entity_cooccurrences (
    entity_a        UUID NOT NULL REFERENCES entities (id),
    entity_b        UUID NOT NULL REFERENCES entities (id),
    CONSTRAINT entity_cooccurrences_ordered CHECK (entity_a < entity_b),
    -- 歸零的列由 adapter 刪掉，所以 ≥ 1。
    document_count  INTEGER NOT NULL CHECK (document_count >= 1),
    first_seen      TIMESTAMPTZ NOT NULL,
    last_seen       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (entity_a, entity_b)
);

-- PK 已涵蓋「以 entity_a 開頭」的查詢；這支給「以 entity_b 開頭」（某實體的全部鄰居要查兩邊）。
CREATE INDEX idx_entity_cooccurrences_b ON entity_cooccurrences (entity_b);

CREATE TABLE chunk_entity_state (
    document_id             UUID PRIMARY KEY REFERENCES documents (id) ON DELETE CASCADE,
    chunk_strategy          TEXT NOT NULL,
    -- ≥ 0 而非 0021 的 ≥ 1：文件沒有任何段落時對應是空的，cooccurrence crate 寫入策略 '' 版本 0。
    chunk_strategy_version  INTEGER NOT NULL CHECK (chunk_strategy_version >= 0),
    -- 依 seq 排序後串接段落 id 的 sha256 hex；段落重切後值會變，對帳用它判斷「對應過時」。
    chunk_ids_hash          TEXT NOT NULL,
    extractor_version       TEXT NOT NULL,
    mapper_version          INTEGER NOT NULL CHECK (mapper_version >= 0),
    -- 因單段實體數超過 K 整段跳過的段落數（D9-5）。
    skipped_chunks          INTEGER NOT NULL CHECK (skipped_chunks >= 0),
    mapped_at               TIMESTAMPTZ NOT NULL
);
