//! 段落 ↔ 實體對應與共現配對規則（ADR-016 D9，M2）。
//!
//! **純計算**：輸入一份文件的「實體出現位置」與「段落區間」，輸出 [`storage_core::DocumentMapping`]，
//! 交給 [`storage_core::ChunkEntityStore::replace_document_mapping`] 原子取代。所有「哪些算、哪些不算」的規則
//! 都集中在這裡，storage 只做 diff-replace 與計數。
//!
//! # 規則（每條都有測試）
//!
//! 1. **位置對段落**：出現位置 `offset`（串接文字的字元 offset，與段落 `start_char..end_char` 同一個座標系）
//!    落在段落的左閉右開區間內，就算這段提到該實體。段落重疊時（`fixed` 300/100），同一個出現位置可能
//!    落在兩段——兩段都算（段落檢索本來就要能從任一段找到它）。
//! 2. **同 offset 不配對**：同一份文件裡 offset 相同的實體，彼此之間**不形成配對**。這些是衍生關係
//!    （URL 與從它抽出來的網域、Email 與其網域、帳號與其網域；2026-12-07 開發 DB 實測 382 筆，
//!    類型分佈 url-domain／domain-url 327、email-domain 38、account-* 17）。兩者共現只是因為一個字串
//!    包含另一個，沒有情報意義。規則只看位置不看類型，以後新增衍生類型也自動適用。
//!    它們各自與段內**其他**實體的配對照常產生。
//! 3. **單段實體上限 K**（D9-5 owner 裁決）：一段裡相異實體數超過 `max_entities_per_chunk`，
//!    **整段不產生配對**（IOC 清單段落：只是列在一起，配對數是 n²），計入 `skipped_chunks`。
//!    `chunk_entities` 照常寫（段落→實體的檢索仍然有用），只是不貢獻配對。
//! 4. **文件層級去重**（D9-4 owner 裁決：權重是 `document_count`）：同一對在同一份文件的多個段落出現，
//!    這份文件只貢獻一次（[`storage_core::DocumentMapping::pairs`] 是集合）。重疊區因此不會灌水。
//! 5. **自環**：同一個實體不和自己配對（[`storage_core::EntityPair::new`] 回 `None`）。
//!
//! 不在這裡：組織名單比對（M5，另一個來源 `gazetteer`）、merge 後 entity_id 的改寫（呼叫端讀的就是
//! 已改寫的 extraction）。

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use storage_core::{
    ChunkEntity, ChunkEntitySource, DocumentChunk, DocumentMapping, EntityPair, MappingState,
};
use uuid::Uuid;

/// 對應規則版本。**規則一改就要升**——`chunk_entity_state.mapper_version` 靠它判斷舊對應是否過時，
/// `--rebuild` 才會重算。
pub const MAPPER_VERSION: u32 = 1;

/// 單段相異實體數上限的預設值（D9-5）。
///
/// 2026-12-07 開發 DB 實測 4,783 個有實體的段落：p50=1、p90=2、p99=6、max=11，50 不會誤擋。
/// **但那批全是 JSON 匯入的 `record` 段落**，IOC 清單類長文還沒進來；50 個實體 = 1,225 對，
/// 是擋住「數百個 hash 列在一起」的保守上限。有網頁／報告語料後要用實測分佈重定。
pub const DEFAULT_MAX_ENTITIES_PER_CHUNK: usize = 50;

/// 一個實體在文件中的一次出現。
///
/// 由呼叫端從 `entity_extractions` 轉來：**沒有 `text_offset` 的紀錄要先濾掉**
/// （組織、人物目前一律沒有 offset，見 entity-worker `extract.rs`），它們不屬於任何段落。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Mention {
    pub entity_id: Uuid,
    /// 串接文字（`storage_core::chunk_source_text`）的字元 offset。
    pub offset: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MapperConfig {
    pub max_entities_per_chunk: usize,
}

impl Default for MapperConfig {
    fn default() -> Self {
        Self {
            max_entities_per_chunk: DEFAULT_MAX_ENTITIES_PER_CHUNK,
        }
    }
}

/// 對應結果的附帶統計（指標與 log 用，不寫進資料庫）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MappingReport {
    /// 沒落在任何段落的出現次數（例如抽取掃描範圍超過段落、或段落是舊的）。
    pub unmapped_mentions: u32,
    /// 因同 offset 而排除的實體對（計次，同一對在多段出現算多次）。
    pub excluded_same_offset: u32,
}

/// 這份文件要用哪些輸入版本標記對應（寫進 `chunk_entity_state`）。
#[derive(Debug, Clone, PartialEq)]
pub struct MappingInputs<'a> {
    pub document_id: Uuid,
    /// 依 `seq` 升序；必須全部屬於 `document_id`（同 `ChunkStore::list_document_chunks` 的輸出）。
    pub chunks: &'a [DocumentChunk],
    pub mentions: &'a [Mention],
    /// `entity_extractions.extractor_version`。同一份文件若有多個版本，呼叫端以逗號串接排序後的集合。
    pub extractor_version: String,
    pub mapped_at: DateTime<Utc>,
}

/// 算出一份文件的完整對應。
///
/// 段落為空時回傳空對應（`entities`、`pairs` 都空）——交給 storage 會把舊的貢獻全部撤掉，這是對的：
/// 文件沒有段落就不該有共現。
#[must_use]
pub fn map_document(
    inputs: &MappingInputs<'_>,
    config: MapperConfig,
) -> (DocumentMapping, MappingReport) {
    let mut report = MappingReport::default();
    let mut entities: Vec<ChunkEntity> = Vec::new();
    let mut pairs: BTreeSet<EntityPair> = BTreeSet::new();
    let mut skipped_chunks = 0_u32;

    // 每段：entity -> (次數, 第一次出現位置)；另外記每個實體在本段出現過的 offset 集合，給規則 2 用。
    let mut mapped_mentions = vec![false; inputs.mentions.len()];
    for chunk in inputs.chunks {
        let mut per_entity: BTreeMap<Uuid, (u32, u32)> = BTreeMap::new();
        let mut offsets_of: BTreeMap<Uuid, BTreeSet<u32>> = BTreeMap::new();
        for (i, m) in inputs.mentions.iter().enumerate() {
            if m.offset >= chunk.start_char && m.offset < chunk.end_char {
                mapped_mentions[i] = true;
                let slot = per_entity.entry(m.entity_id).or_insert((0, m.offset));
                slot.0 += 1;
                slot.1 = slot.1.min(m.offset);
                offsets_of.entry(m.entity_id).or_default().insert(m.offset);
            }
        }
        if per_entity.is_empty() {
            continue;
        }
        for (&entity_id, &(mention_count, first_char)) in &per_entity {
            entities.push(ChunkEntity {
                chunk_id: chunk.id,
                document_id: inputs.document_id,
                entity_id,
                source: ChunkEntitySource::Extraction,
                mention_count,
                first_char,
            });
        }

        // 規則 3：超過 K 整段不配對。
        if per_entity.len() > config.max_entities_per_chunk {
            skipped_chunks += 1;
            continue;
        }
        let ids: Vec<Uuid> = per_entity.keys().copied().collect();
        for (i, &x) in ids.iter().enumerate() {
            for &y in &ids[i + 1..] {
                // 規則 2：只要兩個實體在本段有任何一次出現 offset 相同，就視為衍生、不配對。
                // 用「本段的 offset 交集非空」而不是「全文」：段落之外的巧合不該影響本段。
                let (ox, oy) = (&offsets_of[&x], &offsets_of[&y]);
                if ox.intersection(oy).next().is_some() {
                    report.excluded_same_offset += 1;
                    continue;
                }
                // 規則 5 由 EntityPair::new 處理（x != y 在這裡已成立，ids 來自 map key）。
                if let Some(pair) = EntityPair::new(x, y) {
                    pairs.insert(pair);
                }
            }
        }
    }
    report.unmapped_mentions =
        u32::try_from(mapped_mentions.iter().filter(|m| !**m).count()).unwrap_or(u32::MAX);

    let (strategy, strategy_version) = inputs
        .chunks
        .first()
        .map(|c| (c.strategy.clone(), c.strategy_version))
        .unwrap_or_else(|| (String::new(), 0));
    let mapping = DocumentMapping {
        document_id: inputs.document_id,
        entities,
        pairs,
        state: MappingState {
            chunk_strategy: strategy,
            chunk_strategy_version: strategy_version,
            chunk_ids_hash: chunk_ids_hash(inputs.chunks),
            extractor_version: inputs.extractor_version.clone(),
            mapper_version: MAPPER_VERSION,
            skipped_chunks,
            mapped_at: inputs.mapped_at,
        },
    };
    (mapping, report)
}

/// 段落 id 的摘要：依輸入順序（`seq` 升序）串接 id 的 sha256 hex。段落重切後值會變，
/// 對帳拿它比對「對應是不是用現在的段落算的」。空段落回空字串的雜湊（固定值）。
#[must_use]
pub fn chunk_ids_hash(chunks: &[DocumentChunk]) -> String {
    let mut hasher = Sha256::new();
    for chunk in chunks {
        hasher.update(chunk.id.as_bytes());
    }
    hex::encode(hasher.finalize())
}
