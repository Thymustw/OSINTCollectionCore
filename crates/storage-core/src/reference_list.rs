//! 外部參考名單（ADR-018 M-b；migration `0023`）。
//!
//! 名單（MITRE ATT&CK intrusion-set、台灣機關名錄、Wikidata 子集、自建別名表）是**外部知識**，
//! 不是本系統觀察到的證據，所以存在獨立的參考表、**不**掛 FK 到 `entities`（owner 裁決 Q1 (a)）。
//!
//! 獨立 capability，不塞進 [`crate::traits::RelationalStore`]（理由同 [`crate::ChunkStore`]）。
//!
//! # key 由誰算
//!
//! `normalized_key` 只能經 [`ReferenceAliasInput::new`] 用 `name_lexicon::normalize_key` 算出來——
//! 欄位是私有的，型別上不可能把客戶端給的 key 直接寫進 DB（ADR-018 M-b：伺服器端重算、不信任客戶端）。
//! 查詢端也要用同一支函式算 key（[`reference_lookup_key`]），兩邊規則不一致會**靜默查不到**。

use std::collections::BTreeSet;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use core_model::EntityType;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::StorageError;

/// 每個 entry 最多保留幾個別名（去重後）。超過的截掉並計入 [`ImportReport::aliases_truncated`]，不靜默。
pub const REFERENCE_ALIASES_PER_ENTRY_MAX: usize = 64;
/// 單次匯入最多幾個 entry。超過整批拒收（不截斷：截斷一份名單等於靜默少掉後半份）。
pub const REFERENCE_ENTRIES_PER_IMPORT_MAX: usize = 200_000;
/// [`ReferenceListStore::find_entries_by_normalized_key`] 的上限。
pub const REFERENCE_FIND_LIMIT_MAX: u32 = 100;
/// [`ReferenceListStore::list_reference_versions`] 的上限。
pub const REFERENCE_VERSION_LIST_LIMIT_MAX: u32 = 100;
/// [`ReferenceListStore::list_reference_lists`] 一次最多回幾份名單（名單本來就只有個位數）。
pub const REFERENCE_LISTS_MAX: u32 = 1000;

const NAME_MAX: usize = 64;
const SOURCE_URL_MAX: usize = 2048;
const LICENSE_MAX: usize = 1024;
const ATTRIBUTION_MAX: usize = 8192;
const VERSION_MAX: usize = 64;
const EXTERNAL_ID_MAX: usize = 128;
const TEXT_MAX: usize = 512;
const LANG_MAX: usize = 35;
const IMPORTED_BY_MAX: usize = 256;

/// 一份名單的描述（`reference_lists`）。匯入新版本時以這份覆寫 `source_url`／`license`／`attribution`。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceListMeta {
    /// `^[a-z0-9][a-z0-9-]{0,63}$`。
    pub name: String,
    pub source_url: String,
    pub license: String,
    /// 必須附上的顯名／版權聲明全文。
    pub attribution: String,
}

/// 一次匯入的版本資訊（`reference_list_versions`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceVersionMeta {
    /// 人看的版本標籤（ATT&CK `20.1`、或匯入日期）。同一 list 內唯一。
    pub version: String,
    pub fetched_at: DateTime<Utc>,
    /// 原始檔 sha256，64 字元小寫 hex。
    pub source_sha256: String,
    /// 匯入者（API principal.subject）。
    pub imported_by: String,
}

/// 一個別名。只能用 [`Self::new`] 建（key 由伺服器端計算，見模組說明）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceAliasInput {
    alias: String,
    lang: Option<String>,
    normalized_key: String,
}

impl ReferenceAliasInput {
    /// `alias` 前後空白會去掉；`lang` 空字串視為 `None`。
    #[must_use]
    pub fn new(alias: &str, lang: Option<&str>) -> Self {
        let alias = alias.trim().to_string();
        let normalized_key = name_lexicon::normalize_key(&alias);
        Self {
            alias,
            lang: lang
                .map(str::trim)
                .filter(|l| !l.is_empty())
                .map(str::to_string),
            normalized_key,
        }
    }

    #[must_use]
    pub fn alias(&self) -> &str {
        &self.alias
    }

    #[must_use]
    pub fn lang(&self) -> Option<&str> {
        self.lang.as_deref()
    }

    #[must_use]
    pub fn normalized_key(&self) -> &str {
        &self.normalized_key
    }
}

/// 查詢用 key：與 [`ReferenceAliasInput::new`] 同一支函式。空字串代表名稱沒有字母或數字，不要拿去查。
#[must_use]
pub fn reference_lookup_key(name: &str) -> String {
    name_lexicon::normalize_key(name)
}

/// 名單裡的一個對象。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceEntryInput {
    pub external_id: String,
    pub entity_type: EntityType,
    pub canonical_name: String,
    pub aliases: Vec<ReferenceAliasInput>,
}

/// [`prepare_reference_import`] 的輸出：去重、去空 key、截斷之後真正要寫的內容與計數。
/// postgres／sqlite／mock 共用，確保三邊計數一致。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedReferenceImport {
    pub entries: Vec<PreparedReferenceEntry>,
    pub alias_count: u64,
    /// 同一 entry 內 key 相同而合併的別名數（例如 `APT28` 與 `APT 28`；保留第一個出現的原文）。
    pub aliases_merged: u64,
    /// key 是空字串（沒有任何字母或數字）而丟掉的別名數。
    pub aliases_dropped_empty: u64,
    /// 超過 [`REFERENCE_ALIASES_PER_ENTRY_MAX`] 而截掉的別名數。
    pub aliases_truncated: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedReferenceEntry {
    pub external_id: String,
    pub entity_type: EntityType,
    pub canonical_name: String,
    pub aliases: Vec<ReferenceAliasInput>,
}

/// `reference_lists` 的一列。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceList {
    pub id: Uuid,
    pub name: String,
    pub source_url: String,
    pub license: String,
    pub attribution: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// `reference_list_versions` 的一列。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceListVersion {
    pub id: Uuid,
    pub list_id: Uuid,
    pub version: String,
    pub fetched_at: DateTime<Utc>,
    pub source_sha256: String,
    pub key_normalizer: String,
    pub entry_count: u64,
    pub alias_count: u64,
    pub aliases_truncated: u64,
    pub active: bool,
    pub imported_at: DateTime<Utc>,
    pub imported_by: String,
}

/// `reference_list_entries` 的一列。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceEntry {
    pub id: Uuid,
    pub version_id: Uuid,
    pub external_id: String,
    pub entity_type: EntityType,
    pub canonical_name: String,
}

/// `reference_list_aliases` 的一列。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceAlias {
    pub entry_id: Uuid,
    pub alias: String,
    pub lang: Option<String>,
    pub normalized_key: String,
}

/// 查詢命中：entry、它的全部別名、所屬名單與（active）版本。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceMatch {
    pub entry: ReferenceEntry,
    /// 依 `normalized_key` 升序，最多 [`REFERENCE_ALIASES_PER_ENTRY_MAX`] 筆（匯入時已截斷，所以是全部）。
    pub aliases: Vec<ReferenceAlias>,
    pub list: ReferenceList,
    pub version: ReferenceListVersion,
}

/// 名單＋目前 active 版本（`GET /reference-lists`、`/ops`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceListInfo {
    pub list: ReferenceList,
    /// 沒有 active 版本（理論上只會在手動改 DB 後出現）時為 `None`。
    pub active_version: Option<ReferenceListVersion>,
    pub version_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportOutcome {
    /// 建了新版本並切成 active。
    Imported,
    /// 同一 list 已有相同 `source_sha256` 的版本：什麼都沒寫。計數是那個既有版本的。
    /// 既有版本若不是 active **不會**自動切回——要切回用 [`ReferenceListStore::activate_version`]。
    Unchanged,
}

/// 匯入結果。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    pub outcome: ImportOutcome,
    pub list_id: Uuid,
    pub list_name: String,
    pub version_id: Uuid,
    pub version: String,
    pub source_sha256: String,
    pub entry_count: u64,
    pub alias_count: u64,
    pub aliases_truncated: u64,
    /// 只有 `Imported` 有意義（`Unchanged` 為 0：這兩項沒有存進 DB）。
    pub aliases_merged: u64,
    pub aliases_dropped_empty: u64,
    /// 這個版本現在是不是 active。
    pub active: bool,
    /// `Imported` 時，被換下來的舊 active 版本標籤（第一次匯入為 `None`）。
    pub previous_active_version: Option<String>,
}

/// [`ReferenceListStore::activate_version`] 的結果。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivateReport {
    pub list_name: String,
    pub activated: ReferenceListVersion,
    /// 被換下來的舊 active 版本標籤；本來就是 active 時為 `None`（no-op）。
    pub previous_active_version: Option<String>,
}

#[async_trait]
pub trait ReferenceListStore: Send + Sync {
    /// 在**一個交易**內：
    /// 1. 建立或鎖住 `reference_lists` 的列（同一 list 的並行匯入會排隊）；
    /// 2. 同一 list 已有相同 `source_sha256` 的版本 → 不寫任何東西，回 `Unchanged`；
    /// 3. 以 `list` 覆寫名單的 `source_url`／`license`／`attribution`；
    /// 4. 建版本（`active = false`）→ 寫 entries／aliases → 寫計數；
    /// 5. 舊 active 設 false、新版本設 true。
    ///
    /// 任何一步失敗整個回滾：舊 active 不變、沒有殘留的版本列。
    /// 先過 [`validate_reference_import`]，不過回 `Configuration` 不寫入。
    /// 同一 list 內 `external_id` 重複由 DB UNIQUE 擋下（回 `Conflict`，整批回滾）；
    /// 同一 list 內 `version` 標籤重複也是 `Conflict`（換了檔案卻沿用舊標籤）。
    async fn import_version(
        &self,
        list: &ReferenceListMeta,
        version: &ReferenceVersionMeta,
        entries: &[ReferenceEntryInput],
    ) -> Result<ImportReport, StorageError>;

    /// 把指定版本切成 active（同一交易內舊 active 設 false）。這是「回退到舊版本」的路徑。
    /// 名單或版本不存在回 `NotFound`；本來就是 active 時是 no-op。
    async fn activate_version(
        &self,
        list_name: &str,
        version: &str,
    ) -> Result<ActivateReport, StorageError>;

    /// 只查 **active** 版本。`key` 必須是 [`reference_lookup_key`] 算出來的；空字串回空。
    /// 依（名單名稱、external_id）升序，`limit` 夾在 1..=[`REFERENCE_FIND_LIMIT_MAX`]。
    async fn find_entries_by_normalized_key(
        &self,
        key: &str,
        entity_type: Option<EntityType>,
        limit: u32,
    ) -> Result<Vec<ReferenceMatch>, StorageError>;

    /// 全部名單（依名稱升序，最多 [`REFERENCE_LISTS_MAX`] 份）＋ active 版本與版本數。
    async fn list_reference_lists(&self) -> Result<Vec<ReferenceListInfo>, StorageError>;

    /// 某份名單的版本，依 `imported_at` 降序（新的在前）。名單不存在回 `NotFound`。
    async fn list_reference_versions(
        &self,
        list_name: &str,
        limit: u32,
    ) -> Result<Vec<ReferenceListVersion>, StorageError>;

    /// 一個 entry 的別名，依 `normalized_key` 升序。`limit` 夾在 1..=[`REFERENCE_ALIASES_PER_ENTRY_MAX`]。
    /// entry 不存在回空 vec。
    async fn get_entry_aliases(
        &self,
        entry_id: Uuid,
        limit: u32,
    ) -> Result<Vec<ReferenceAlias>, StorageError>;
}

fn invalid(message: impl Into<String>) -> StorageError {
    StorageError::Configuration {
        message: message.into(),
    }
}

fn check_len(field: &str, value: &str, max: usize) -> Result<(), StorageError> {
    let n = value.chars().count();
    if n == 0 || n > max {
        return Err(invalid(format!(
            "{field} 長度必須是 1–{max} 字元（目前 {n}）"
        )));
    }
    Ok(())
}

/// 名單名稱格式：`^[a-z0-9][a-z0-9-]{0,63}$`。
#[must_use]
pub fn is_valid_reference_list_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= NAME_MAX
        && bytes[0] != b'-'
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// 64 字元小寫 hex。
#[must_use]
pub fn is_valid_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// 匯入前的格式與上限檢查（postgres／sqlite／mock 共用）。
///
/// **不檢查** `external_id` 重複——那由 DB UNIQUE 擋下並整批回滾（conformance 用它驗交易）。
/// API 層另外先檢查一次，讓使用者拿到指出是哪個 id 的 422，而不是 DB 原文。
pub fn validate_reference_import(
    list: &ReferenceListMeta,
    version: &ReferenceVersionMeta,
    entries: &[ReferenceEntryInput],
) -> Result<(), StorageError> {
    if !is_valid_reference_list_name(&list.name) {
        return Err(invalid(format!(
            "名單名稱 `{}` 不合法：只能用小寫英數字與連字號、首字不可是連字號、最多 {NAME_MAX} 字元",
            list.name
        )));
    }
    check_len("source_url", &list.source_url, SOURCE_URL_MAX)?;
    check_len("license", &list.license, LICENSE_MAX)?;
    check_len("attribution", &list.attribution, ATTRIBUTION_MAX)?;
    check_len("version", &version.version, VERSION_MAX)?;
    check_len("imported_by", &version.imported_by, IMPORTED_BY_MAX)?;
    if !is_valid_sha256_hex(&version.source_sha256) {
        return Err(invalid(
            "source_sha256 必須是 64 字元小寫 hex（原始檔的 sha256，不是解析後 JSON 的）",
        ));
    }
    if entries.is_empty() {
        return Err(invalid(
            "entries 是空的。空版本切成 active 等於把整份名單清空；要停用名單請改用切換版本",
        ));
    }
    if entries.len() > REFERENCE_ENTRIES_PER_IMPORT_MAX {
        return Err(invalid(format!(
            "entries 有 {} 筆，超過單次匯入上限 {REFERENCE_ENTRIES_PER_IMPORT_MAX}。請拆成多份名單",
            entries.len()
        )));
    }
    for entry in entries {
        check_len("external_id", &entry.external_id, EXTERNAL_ID_MAX)?;
        check_len(
            &format!("canonical_name（{}）", entry.external_id),
            &entry.canonical_name,
            TEXT_MAX,
        )?;
        for alias in &entry.aliases {
            check_len(
                &format!("alias（{}）", entry.external_id),
                alias.alias(),
                TEXT_MAX,
            )?;
            if let Some(lang) = alias.lang() {
                check_len(&format!("lang（{}）", entry.external_id), lang, LANG_MAX)?;
            }
            // key 只會比原文短或等長（刪字）……除非大小寫展開；以 DB CHECK 的上限為準。
            if alias.normalized_key().chars().count() > TEXT_MAX {
                return Err(invalid(format!(
                    "alias（{}）正規化後超過 {TEXT_MAX} 字元",
                    entry.external_id
                )));
            }
        }
    }
    Ok(())
}

/// 去空 key → 同 entry 內依 key 去重（保留第一個）→ 截斷到 [`REFERENCE_ALIASES_PER_ENTRY_MAX`]。
/// 去完沒有任何別名的 entry 仍保留（查不到但可追溯；計數照算）。
#[must_use]
pub fn prepare_reference_import(entries: &[ReferenceEntryInput]) -> PreparedReferenceImport {
    let mut out = Vec::with_capacity(entries.len());
    let (mut alias_count, mut merged, mut dropped, mut truncated) = (0_u64, 0_u64, 0_u64, 0_u64);
    for entry in entries {
        let mut seen = BTreeSet::new();
        let mut kept = Vec::new();
        for alias in &entry.aliases {
            if alias.normalized_key().is_empty() {
                dropped += 1;
                continue;
            }
            if !seen.insert(alias.normalized_key().to_string()) {
                merged += 1;
                continue;
            }
            if kept.len() >= REFERENCE_ALIASES_PER_ENTRY_MAX {
                truncated += 1;
                continue;
            }
            kept.push(alias.clone());
        }
        alias_count += kept.len() as u64;
        out.push(PreparedReferenceEntry {
            external_id: entry.external_id.clone(),
            entity_type: entry.entity_type,
            canonical_name: entry.canonical_name.clone(),
            aliases: kept,
        });
    }
    PreparedReferenceImport {
        entries: out,
        alias_count,
        aliases_merged: merged,
        aliases_dropped_empty: dropped,
        aliases_truncated: truncated,
    }
}

/// DB 整數欄位 → `u64`。負值視為資料損壞。
pub fn reference_count(value: i64, field: &str) -> Result<u64, StorageError> {
    u64::try_from(value).map_err(|_| StorageError::CorruptionSuspected {
        message: format!("{field} 是負值 {value}"),
    })
}

/// `u64` 計數 → DB 的 INTEGER（i32）。超過上限代表輸入沒先過驗證。
pub fn reference_count_i32(value: u64, field: &str) -> Result<i32, StorageError> {
    i32::try_from(value).map_err(|_| StorageError::Configuration {
        message: format!("{field} = {value} 超過資料庫欄位上限"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, aliases: &[&str]) -> ReferenceEntryInput {
        ReferenceEntryInput {
            external_id: id.into(),
            entity_type: EntityType::ThreatActor,
            canonical_name: aliases.first().copied().unwrap_or("x").into(),
            aliases: aliases
                .iter()
                .map(|a| ReferenceAliasInput::new(a, Some("en")))
                .collect(),
        }
    }

    #[test]
    fn alias_key_is_server_side_normalized() {
        let a = ReferenceAliasInput::new("  國家安全部 ", Some(" zh-tw "));
        assert_eq!(a.alias(), "國家安全部");
        assert_eq!(a.lang(), Some("zh-tw"));
        assert_eq!(a.normalized_key(), "国家安全部");
        assert_eq!(reference_lookup_key("国家 安全部"), a.normalized_key());
        assert_eq!(ReferenceAliasInput::new("x", Some("")).lang(), None);
    }

    #[test]
    fn prepare_merges_drops_and_truncates_with_counts() {
        let many: Vec<String> = (0..70).map(|i| format!("alias{i}")).collect();
        let many_refs: Vec<&str> = many.iter().map(String::as_str).collect();
        let prepared = prepare_reference_import(&[
            entry("G0007", &["APT28", "APT 28", "apt-28", "---", "Fancy Bear"]),
            entry("G9999", &many_refs),
        ]);
        assert_eq!(prepared.entries[0].aliases.len(), 2);
        assert_eq!(
            prepared.entries[0].aliases[0].alias(),
            "APT28",
            "保留第一個原文"
        );
        assert_eq!(prepared.aliases_merged, 2);
        assert_eq!(prepared.aliases_dropped_empty, 1);
        assert_eq!(
            prepared.entries[1].aliases.len(),
            REFERENCE_ALIASES_PER_ENTRY_MAX
        );
        assert_eq!(prepared.aliases_truncated, 70 - 64);
        assert_eq!(prepared.alias_count, 2 + 64);
    }

    #[test]
    fn validation_rejects_bad_input() {
        let list = ReferenceListMeta {
            name: "mitre-attack-enterprise".into(),
            source_url: "https://example.invalid/x".into(),
            license: "l".into(),
            attribution: "a".into(),
        };
        let version = ReferenceVersionMeta {
            version: "20.1".into(),
            fetched_at: Utc::now(),
            source_sha256: "a".repeat(64),
            imported_by: "admin".into(),
        };
        let entries = vec![entry("G0007", &["APT28"])];
        validate_reference_import(&list, &version, &entries).expect("合法");

        let bad_name = ReferenceListMeta {
            name: "Bad_Name".into(),
            ..list.clone()
        };
        assert!(validate_reference_import(&bad_name, &version, &entries).is_err());
        let bad_sha = ReferenceVersionMeta {
            source_sha256: "A".repeat(64),
            ..version.clone()
        };
        assert!(validate_reference_import(&list, &bad_sha, &entries).is_err());
        assert!(
            validate_reference_import(&list, &version, &[]).is_err(),
            "空名單要拒收"
        );
        assert!(is_valid_reference_list_name("tw-gov-agencies"));
        assert!(!is_valid_reference_list_name("-x"));
        assert!(!is_valid_reference_list_name(&"a".repeat(65)));
    }
}
