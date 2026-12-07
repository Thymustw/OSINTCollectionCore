//! 段落 ↔ 實體對應與實體共現（ADR-016 D9，M1）。
//!
//! 兩張表：
//! - `chunk_entities`：哪個段落提到哪個實體（canonical；由 extraction 的字元 offset 對段落區間算出）。
//! - `entity_cooccurrences`：兩個實體在**幾份文件**的同一段裡一起出現（`document_count`，D9-4 裁決的權重）。
//!   可由「每份文件的配對集合」全量重算，是彙總值。
//!
//! **配對規則不在這裡。** 哪些段落算、哪些配對要排除（同 offset 衍生配對、單段實體超過 K 整段跳過）
//! 由呼叫端的純函式庫決定（M2），這裡只負責：在一個交易裡用新結果取代整份文件的舊結果，
//! 並依「這份文件之前有沒有這一對、之後有沒有」對 `document_count` 加減 1。所以重送同一事件是 no-op。
//!
//! 獨立 capability，不塞進 [`crate::traits::RelationalStore`]（理由同 [`crate::ChunkStore`]）。

use std::collections::BTreeSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::StorageError;

/// 對應從哪來。`Gazetteer` 是 M5 的名單比對（D9-2 (a)：cooccurrence-worker 直接比對段落）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkEntitySource {
    Extraction,
    Gazetteer,
}

impl ChunkEntitySource {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Extraction => "extraction",
            Self::Gazetteer => "gazetteer",
        }
    }

    pub fn parse(value: &str) -> Result<Self, StorageError> {
        match value {
            "extraction" => Ok(Self::Extraction),
            "gazetteer" => Ok(Self::Gazetteer),
            other => Err(StorageError::Configuration {
                message: format!("chunk_entities.source 不認得 `{other}`"),
            }),
        }
    }
}

/// `chunk_entities` 的一列：某段落提到某實體幾次。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkEntity {
    pub chunk_id: Uuid,
    pub document_id: Uuid,
    pub entity_id: Uuid,
    pub source: ChunkEntitySource,
    /// ≥ 1。
    pub mention_count: u32,
    /// 這個實體在段落內第一次出現的位置（串接文字的字元 offset，不是段內 offset）。
    pub first_char: u32,
}

/// 無向實體配對，建構時保證 `a < b`（以 UUID 位元組序；PG `uuid` 比較與小寫連字號字串的字典序一致）。
///
/// 自環（`a == b`，例如兩個實體被 merge 成同一個）建不出來，回 `None`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EntityPair {
    a: Uuid,
    b: Uuid,
}

impl EntityPair {
    #[must_use]
    pub fn new(x: Uuid, y: Uuid) -> Option<Self> {
        match x.cmp(&y) {
            std::cmp::Ordering::Less => Some(Self { a: x, b: y }),
            std::cmp::Ordering::Greater => Some(Self { a: y, b: x }),
            std::cmp::Ordering::Equal => None,
        }
    }

    #[must_use]
    pub fn a(&self) -> Uuid {
        self.a
    }

    #[must_use]
    pub fn b(&self) -> Uuid {
        self.b
    }
}

/// 一份文件的完整對應結果。呼叫端（M2 純函式庫）算好後整份交給
/// [`ChunkEntityStore::replace_document_mapping`]。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentMapping {
    pub document_id: Uuid,
    pub entities: Vec<ChunkEntity>,
    /// 這份文件貢獻的配對集合（已排除衍生配對、已跳過超過 K 的段落）。集合語意：一份文件對一對只算一次。
    pub pairs: BTreeSet<EntityPair>,
    pub state: MappingState,
}

/// `chunk_entity_state`：對應是用哪一版段落／抽取算的，給對帳判斷「是否過時」。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MappingState {
    pub chunk_strategy: String,
    pub chunk_strategy_version: u32,
    /// 對應時段落 id 的摘要（依 seq 排序後串接的 sha256 hex）。段落重切後值會變。
    pub chunk_ids_hash: String,
    pub extractor_version: String,
    pub mapper_version: u32,
    /// 因單段實體數超過 K 而整段跳過的段落數（D9-5）。
    pub skipped_chunks: u32,
    pub mapped_at: DateTime<Utc>,
}

/// `replace_document_mapping` 對 `entity_cooccurrences` 做了什麼。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct MappingDelta {
    /// `document_count` +1 的配對（這份文件新出現的）。
    pub pairs_added: Vec<EntityPair>,
    /// `document_count` −1 的配對（這份文件不再有的）。
    pub pairs_removed: Vec<EntityPair>,
    /// 其中 −1 後歸零、整列刪掉的配對（投影要刪邊）。
    pub pairs_deleted: Vec<EntityPair>,
}

impl MappingDelta {
    /// 有任何配對計數改變（投影需要通知）。
    #[must_use]
    pub fn changed_pairs(&self) -> BTreeSet<EntityPair> {
        self.pairs_added
            .iter()
            .chain(&self.pairs_removed)
            .copied()
            .collect()
    }
}

/// `entity_cooccurrences` 的一列。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityCooccurrence {
    pub pair: EntityPair,
    /// ≥ 1（歸零的列會被刪掉）。
    pub document_count: u32,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
}

/// 對帳統計（`/ops/cooccurrence` 用，M3）。
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct CooccurrenceStats {
    /// 有 `chunk_entity_state` 的文件數。
    pub mapped_documents: u64,
    pub chunk_entities: u64,
    pub pairs: u64,
    /// `chunk_entities` 指向已不存在段落的列數（重切後、重新對應前的過渡期）。
    pub orphan_chunk_entities: u64,
    pub skipped_chunks: u64,
    /// `chunk_entities.entity_id` 指向已被 merge（`entities.merged_into IS NOT NULL`）的實體的列數。
    /// merge 會改寫 `entity_extractions` 但不會重算對應，所以這些是過時對應；不為 0 時跑
    /// `osint-cooccurrence-worker --rebuild`（目前沒有 `entity.merged` producer，不會自動重算）。
    pub merged_entity_refs: u64,
    /// 「有段落、且有 `entity_extracted` provenance claim，但沒有 `chunk_entity_state`」的文件數：
    /// 兩個輸入都齊了卻還沒對應。cooccurrence-worker 停著、落後、或處理失敗時會 > 0。
    pub unmapped_ready_documents: u64,
}

/// 一份文件裡一筆「有 `text_offset`」的實體抽取（[`ChunkEntityStore::list_document_mentions`]）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocumentMention {
    /// `entity_extractions.entity_id` 原值（merge 已改寫成 survivor）。
    pub entity_id: Uuid,
    /// 串接文字的字元 offset（同 `document_chunks.start_char` 的座標系）。
    pub offset: u32,
    pub extractor_version: String,
}

#[async_trait]
pub trait ChunkEntityStore: Send + Sync {
    /// 在**同一個交易**裡：
    /// 1. 讀這份文件舊的配對集合（由上一次寫入的 `chunk_entity_pairs` 決定，見 migration 0022）；
    /// 2. 刪掉這份文件舊的 `chunk_entities`／配對，寫入 `mapping` 的新值；
    /// 3. 舊有新無的配對 `document_count − 1`（歸零刪列）、新有舊無的 `+ 1`（不存在就建，`first_seen = mapped_at`）；
    ///    兩邊都有的只更新 `last_seen`；
    /// 4. upsert `chunk_entity_state`。
    ///
    /// 同一個 `mapping` 重送 → `MappingDelta` 全空、計數不變（冪等）。
    /// 兩份文件同時更新同一對時，計數必須正確（列鎖或等價機制）。
    ///
    /// 檢查（[`validate_mapping`]）不過回 `Configuration` 不寫入。文件不存在回 `NotFound`。
    async fn replace_document_mapping(
        &self,
        mapping: &DocumentMapping,
    ) -> Result<MappingDelta, StorageError>;

    /// 刪掉一份文件的所有對應與配對貢獻（計數照規則 −1），回傳影響到的配對。文件不存在是 no-op。
    /// 文件被刪除時由 FK CASCADE 處理 `chunk_entities`，但**計數不會跟著減**——所以刪文件前要先呼叫這個。
    /// 已知限制：沒先 clear 就刪了文件，該文件的 `chunk_entity_pairs` 已被 CASCADE 帶走，計數會永久多算，
    /// 只能由「從 `chunk_entity_pairs` 全量重算 `document_count`」的對帳修正（M3）。目前沒有刪文件的 API。
    async fn clear_document_mapping(&self, document_id: Uuid)
    -> Result<MappingDelta, StorageError>;

    /// 依 `chunk_id`、`entity_id`、`source` 升序（同段同實體可能有 extraction 與 gazetteer 兩列）。
    async fn list_document_chunk_entities(
        &self,
        document_id: Uuid,
    ) -> Result<Vec<ChunkEntity>, StorageError>;

    async fn get_mapping_state(
        &self,
        document_id: Uuid,
    ) -> Result<Option<MappingState>, StorageError>;

    /// 一對的現值；不存在（或已歸零刪掉）回 `None`。投影用它「回 PG 重讀」。
    async fn get_cooccurrence(
        &self,
        pair: EntityPair,
    ) -> Result<Option<EntityCooccurrence>, StorageError>;

    /// 依 (a, b) 升序 keyset 分頁（`--rebuild` 投影用）。`limit` 夾在 1..=1000。
    async fn list_cooccurrences(
        &self,
        after: Option<EntityPair>,
        limit: u32,
    ) -> Result<Vec<EntityCooccurrence>, StorageError>;

    async fn cooccurrence_stats(&self) -> Result<CooccurrenceStats, StorageError>;

    /// 一份文件所有「有 `text_offset`」的抽取：(entity_id, offset, extractor_version)。**不截斷**。
    /// entity_id 為 `entity_extractions.entity_id` 原值（merge 已改寫成 survivor）。
    ///
    /// 依 (offset, entity_id) 升序。沒有 offset 的抽取（組織、人物）不回傳——它們不屬於任何段落。
    /// 不能用 `RelationalStore::list_entity_extractions_by_object`：那支夾在 100 筆，
    /// 而單份文件抽取上限是 500，會靜默截斷。`text_offset` 為負值視為資料損壞，回 `CorruptionSuspected`。
    async fn list_document_mentions(
        &self,
        document_id: Uuid,
    ) -> Result<Vec<DocumentMention>, StorageError>;
}

/// `list_cooccurrences` 的上限。
pub const COOCCURRENCE_LIST_LIMIT_MAX: u32 = 1000;

/// `replace_document_mapping` 的輸入檢查，postgres／sqlite 共用。
pub fn validate_mapping(mapping: &DocumentMapping) -> Result<(), StorageError> {
    for entity in &mapping.entities {
        if entity.document_id != mapping.document_id {
            return Err(StorageError::Configuration {
                message: format!(
                    "chunk_entity（段落 {}、實體 {}）屬於文件 {}，不是 {}",
                    entity.chunk_id, entity.entity_id, entity.document_id, mapping.document_id
                ),
            });
        }
        if entity.mention_count == 0 {
            return Err(StorageError::Configuration {
                message: format!(
                    "chunk_entity（段落 {}、實體 {}）的 mention_count 必須 ≥ 1",
                    entity.chunk_id, entity.entity_id
                ),
            });
        }
    }
    // 配對的兩端都要在這份文件的 chunk_entities 裡：配對是「同段共現」推出來的，
    // 有配對卻沒有對應列代表呼叫端算錯（例如用了別份文件的配對），寫進去就是一條查不到出處的邊。
    let present: BTreeSet<Uuid> = mapping.entities.iter().map(|e| e.entity_id).collect();
    for pair in &mapping.pairs {
        for id in [pair.a(), pair.b()] {
            if !present.contains(&id) {
                return Err(StorageError::Configuration {
                    message: format!(
                        "配對 ({}, {}) 的實體 {id} 不在文件 {} 的 chunk_entities 裡",
                        pair.a(),
                        pair.b(),
                        mapping.document_id
                    ),
                });
            }
        }
    }
    Ok(())
}

/// 由舊、新配對集合算出 delta 的加減清單（不含 `pairs_deleted`，那要看資料庫裡的計數）。
/// postgres／sqlite 共用，確保兩邊語意一致。
#[must_use]
pub fn pair_set_diff(
    old: &BTreeSet<EntityPair>,
    new: &BTreeSet<EntityPair>,
) -> (Vec<EntityPair>, Vec<EntityPair>) {
    let added = new.difference(old).copied().collect();
    let removed = old.difference(new).copied().collect();
    (added, removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pair_normalizes_order_and_rejects_self_loop() {
        let (x, y) = (Uuid::now_v7(), Uuid::now_v7());
        let p = EntityPair::new(x, y).expect("不同實體");
        assert_eq!(p, EntityPair::new(y, x).expect("反向"));
        assert!(p.a() < p.b());
        assert!(EntityPair::new(x, x).is_none(), "自環要拒絕");
    }

    /// PG `uuid` 比較是位元組序；SQLite 存小寫連字號字串、比的是字典序。兩者必須一致，
    /// 否則同一對在兩個 adapter 的 (a, b) 不同。小寫十六進位＋固定位置連字號下，字典序＝位元組序。
    #[test]
    fn uuid_byte_order_matches_lowercase_hyphenated_string_order() {
        // workspace 的 uuid 沒開 v4；用簡單的 LCG 撒滿 128 位元（只需要分佈廣，不需要密碼學隨機）。
        let mut x: u128 = 0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c834;
        let mut ids: Vec<Uuid> = (0..500)
            .map(|_| {
                x = x
                    .wrapping_mul(0x2360_ed05_1fc6_5da4_4385_df64_9fcc_f645)
                    .wrapping_add(0x5851_f42d_4c95_7f2d_1405_7b7e_f767_814f);
                Uuid::from_u128(x)
            })
            .collect();
        ids.push(Uuid::nil());
        ids.push(Uuid::max());
        let mut by_bytes = ids.clone();
        by_bytes.sort();
        let mut by_string = ids;
        by_string.sort_by_key(|u| u.hyphenated().to_string());
        assert_eq!(by_bytes, by_string);
    }

    #[test]
    fn diff_is_set_difference() {
        let ids: Vec<Uuid> = (0..4).map(|_| Uuid::now_v7()).collect();
        let p = |i: usize, j: usize| EntityPair::new(ids[i], ids[j]).expect("pair");
        let old: BTreeSet<_> = [p(0, 1), p(1, 2)].into();
        let new: BTreeSet<_> = [p(1, 2), p(2, 3)].into();
        let (added, removed) = pair_set_diff(&old, &new);
        assert_eq!(added, vec![p(2, 3)]);
        assert_eq!(removed, vec![p(0, 1)]);
        let (a2, r2) = pair_set_diff(&new, &new);
        assert!(a2.is_empty() && r2.is_empty(), "重送同一份 → 無變化");
    }
}
