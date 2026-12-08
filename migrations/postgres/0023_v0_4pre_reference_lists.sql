-- ADR-018 M-b：外部參考名單（MITRE ATT&CK、台灣機關名錄、Wikidata 子集、自建別名表）。
--
-- owner 裁決 Q1 (a)：新參考表，不寫進 entity_aliases。名單是「外部知識」，不是本系統觀察到的證據；
-- 寫進 entity_aliases 會迫使先為每一筆名單建一個沒有任何證據的實體（entity_aliases.entity_id 有 FK），
-- 匯入 ATT&CK 就憑空多出幾百個 threat_actor 實體。所以這裡**刻意沒有任何 FK 指向 entities**；
-- 名單命中要不要物化成實體是 M-c／M5（ADR-018 Q8）的事。
--
-- 寫入者只有 storage_core::ReferenceListStore（import_version／activate_version），
-- 入口只有 POST /api/v1/admin/reference-lists/{name}/versions（admin＋稽核，Q2 (a)）。
--
-- reference_lists           一份名單一列：名稱、來源、授權、顯名聲明全文（GET /reference-lists 原樣回傳）。
-- reference_list_versions   每次匯入一列。同一 list 同時最多一個 active（partial unique index）。
--                           舊版本與其 entries 不刪，可追溯、可切回（activate_version）。
-- reference_list_entries    名單裡的一個對象（ATT&CK G 編號／Wikidata Q 號／機關代碼）。
-- reference_list_aliases    對象的名稱與別名，以及伺服器端用 name-lexicon 算的 normalized_key（查詢主路徑）。

CREATE TABLE reference_lists (
    id              UUID PRIMARY KEY,
    -- 小寫英數字與連字號，給 URL path 與 CLI 用（例如 mitre-attack-enterprise、tw-gov-agencies）。
    name            TEXT NOT NULL UNIQUE
                    CONSTRAINT reference_lists_name_format
                    CHECK (name ~ '^[a-z0-9][a-z0-9-]{0,63}$'),
    source_url      TEXT NOT NULL CHECK (length(source_url) BETWEEN 1 AND 2048),
    -- 授權名稱或條款 URL（文字，不做列舉：各來源寫法不一，列舉只會逼人塞「other」）。
    license         TEXT NOT NULL CHECK (length(license) BETWEEN 1 AND 1024),
    -- 必須附上的顯名／版權聲明全文（ATT&CK 版權聲明、政府資料開放授權的顯名字樣）。
    attribution     TEXT NOT NULL CHECK (length(attribution) BETWEEN 1 AND 8192),
    created_at      TIMESTAMPTZ NOT NULL,
    -- 匯入新版本時，以該次請求的 meta 覆寫 source_url／license／attribution 並更新這欄。
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE reference_list_versions (
    id              UUID PRIMARY KEY,
    -- 不帶 CASCADE：刪名單前必須先處理版本，不讓一個 DELETE 靜默帶走全部歷史。
    list_id         UUID NOT NULL REFERENCES reference_lists (id),
    -- 人看的版本標籤（ATT&CK `20.1`、或匯入日期 `2026-12-08`）。切回舊版用它指定。
    version         TEXT NOT NULL CHECK (length(version) BETWEEN 1 AND 64),
    -- 原始檔下載時間（由匯入端提供）。
    fetched_at      TIMESTAMPTZ NOT NULL,
    -- 原始檔（不是解析後 JSON）的 sha256，小寫 hex。同一 list 同一檔案再匯入 → Unchanged。
    source_sha256   TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    -- 算 normalized_key 用的規則版本（name_lexicon::KEY_NORMALIZER_VERSION）。
    -- 規則一改，舊版本的 key 與新查詢對不上而且不報錯，靠這欄判斷要不要重匯。
    key_normalizer  TEXT NOT NULL CHECK (length(key_normalizer) BETWEEN 1 AND 128),
    entry_count     INTEGER NOT NULL CHECK (entry_count >= 0),
    alias_count     INTEGER NOT NULL CHECK (alias_count >= 0),
    -- 每個 entry 超過 alias 上限而被截掉的別名數（不靜默，見 ReferenceListStore）。
    aliases_truncated INTEGER NOT NULL CHECK (aliases_truncated >= 0),
    active          BOOLEAN NOT NULL,
    imported_at     TIMESTAMPTZ NOT NULL,
    -- 匯入者（API principal.subject）。
    imported_by     TEXT NOT NULL CHECK (length(imported_by) BETWEEN 1 AND 256),
    CONSTRAINT reference_list_versions_label_unique UNIQUE (list_id, version),
    -- 同時也是 Unchanged 判斷的等值索引。
    CONSTRAINT reference_list_versions_sha_unique UNIQUE (list_id, source_sha256)
);

-- 同一 list 同時最多一個 active。adapter 在同一交易裡先把舊的設 false 再把新的設 true；
-- 這個 index 是最後一道防線：任何繞過 adapter 的寫入（手動 SQL、未來的 bug）都會被擋下，
-- 而不是讓查詢同時看到兩個版本、回傳重複候選。
CREATE UNIQUE INDEX reference_list_versions_one_active
    ON reference_list_versions (list_id) WHERE active;

CREATE TABLE reference_list_entries (
    id              UUID PRIMARY KEY,
    version_id      UUID NOT NULL REFERENCES reference_list_versions (id) ON DELETE CASCADE,
    -- 來源內的穩定識別碼：ATT&CK G 編號、Wikidata Q 號、機關代碼、自建表自訂 id。
    external_id     TEXT NOT NULL CHECK (length(external_id) BETWEEN 1 AND 128),
    -- core_model::EntityType 的 snake_case（threat_actor、organization…）。
    -- 不在 DB 做列舉 CHECK：與 entities.entity_type 一致，合法值由 adapter 用 EntityType 解析把關，
    -- 新增 type 不需要改 migration。
    entity_type     TEXT NOT NULL CHECK (length(entity_type) BETWEEN 1 AND 64),
    canonical_name  TEXT NOT NULL CHECK (length(canonical_name) BETWEEN 1 AND 512),
    CONSTRAINT reference_list_entries_external_unique UNIQUE (version_id, external_id)
);

CREATE TABLE reference_list_aliases (
    entry_id        UUID NOT NULL REFERENCES reference_list_entries (id) ON DELETE CASCADE,
    -- 原文（匯入檔裡的寫法，不改大小寫不轉繁簡）。
    alias           TEXT NOT NULL CHECK (length(alias) BETWEEN 1 AND 512),
    -- BCP 47 語言標籤（en、zh-tw…）；來源沒有語言資訊時為 NULL。
    lang            TEXT CHECK (lang IS NULL OR length(lang) BETWEEN 1 AND 35),
    -- name_lexicon::normalize_key(alias)，**伺服器端**計算（不信任客戶端）。
    normalized_key  TEXT NOT NULL CHECK (length(normalized_key) BETWEEN 1 AND 512),
    PRIMARY KEY (entry_id, normalized_key)
);

-- 查詢主路徑：normalized_key → entry → version（active）→ list。
CREATE INDEX idx_reference_list_aliases_key ON reference_list_aliases (normalized_key);
