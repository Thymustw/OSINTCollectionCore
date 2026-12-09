//! ADR-018 第 1 段：本機參考名單（`reference_list`）resolution method（里程碑 M-c）。
//!
//! 兩個**同型別**的 Entity 若在同一份名單裡對到同一筆 entry（例如 ATT&CK `G0007`
//! 同時列了 `APT28` 與 `Fancy Bear`），就組一筆 Pending 候選。
//!
//! 和其他 check 函式一樣**只組候選、不寫入**；寫入統一走
//! [`crate::persist::persist_candidate`]。這個模組也**不碰指標**——回傳的
//! [`ReferenceListStats`] 帶齊計數，由呼叫端決定怎麼記（[`crate::ResolverService::resolve_entity`]
//! 經 `reference_list_wiring` 加到 `osint_resolver_reference_list_*_total`）。
//!
//! # 兩套正規化
//!
//! * 名單 key：`name_lexicon::normalize_key`（t2s、全形轉半形、小寫、只留字母數字）。
//! * Entity 的 `normalized_name`：[`core_model::normalize_person_or_org`]（空白壓成一格、小寫；
//!   不轉簡繁、不刪標點）。
//!
//! 兩者不同，所以不能拿名單 key 直接查 `entities.normalized_name`。做法是：
//!
//! 1. 自己這一側：名稱與別名算 key，查名單，拿到命中的 entry；
//! 2. 找另一個 Entity：把 entry 每個別名的**原文**過 `normalize_person_or_org`（另加一組先過
//!    `name_lexicon::fold_for_scan` 的寫法，補簡體與全形），用既有的
//!    `(entity_type, normalized_name)` 等值查詢去找。
//!
//! 已知召回缺口（推論，未量）：兩個 Entity 的名稱都不是名單別名原文寫法時找不到
//! （例如 `APT-28` 對 `Fancy-Bear`）。補這個缺口要在 entities 上加 key 索引（ADR-018 Q-c1）。
//!
//! # 有界性
//!
//! 全部循序 await，沒有 spawn。每次呼叫的上限都在 [`ReferenceListConfig`]；任何一個上限
//! 生效時 [`ReferenceListStats::truncated`] 為 1，候選的 evidence 也帶 `truncated=true`。
//!
//! # 過時的名單版本
//!
//! `version.key_normalizer` 不等於目前的 `name_lexicon::KEY_NORMALIZER_VERSION` 的命中一律丟掉
//! 並計數（fail-closed）：舊規則算的 key 可能誤中也可能漏中，兩種都不該當證據。
//! 注意這裡只看得到「命中了」的過時列，「該中卻沒中」是靜默的，要靠別處的檢查。

use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::Utc;
use core_model::{
    Entity, EntityId, EntityType, METHOD_REFERENCE_LIST, ResolutionCandidate, ResolutionStatus,
    normalize_person_or_org,
};
use name_lexicon::{KEY_NORMALIZER_VERSION, fold_for_scan, normalize_key};
use serde_json::{Value, json};
use storage_core::{REFERENCE_FIND_LIMIT_MAX, ReferenceListStore, ReferenceMatch, RelationalStore};
use tracing::debug;
use uuid::Uuid;

use crate::error::ResolverError;

/// 至少一份名單裡，雙方的 key 都只對到同一筆 entry 時的分數。
///
/// 人工整理的名單，比共用 alias 文字（0.55）強；但刻意壓在預設 `auto_confirm_score`（0.95）
/// 之下——就算有人把 `reference_list` 加進自動核准白名單，也不會只靠這個分數自動合併。
pub const REFERENCE_LIST_SCORE: f64 = 0.80;

/// 所有命中都歧義（任一方的 key 在同一份名單裡對到不只一筆 entry）時的分數。
///
/// 低於預設 `llm_review_score`（0.70）：只能當弱證據，照樣寫成 Pending 讓人審。
/// 實例：ATT&CK 的 `thrip` 同時是 G0030 Lotus Blossom 的別名與 G0076 Thrip 的名稱。
pub const REFERENCE_LIST_AMBIGUOUS_SCORE: f64 = 0.45;

/// evidence 的 `hits` 最多幾筆；超過就截斷並把 `truncated` 設成 true。
const EVIDENCE_HITS_MAX: usize = 8;
/// key 超過這個字元數就不查（名單端的 key 上限也是 512，更長的不可能命中）。
const KEY_CHARS_MAX: usize = 512;
/// `list_entity_aliases_by_entity` 的 limit 上限（trait 契約是 1..=100）。
const ALIAS_LIST_LIMIT_MAX: usize = 100;

const EVIDENCE_SCHEMA: &str = "resolution-evidence/v1";

/// 名單方法的設定。`entity_types` 是已解析的型別；設定檔裡的字串用
/// [`parse_reference_list_entity_types`] 轉。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceListConfig {
    /// `false` 時 [`check_reference_list`] 直接回空，不查任何東西。
    pub enabled: bool,
    /// 只有這些型別的 Entity 會查名單；其他型別直接跳過（計 `skipped_type`）。
    pub entity_types: Vec<EntityType>,
    /// 每個 Entity 最多用幾個 key（名稱 1 個＋別名）。小於 1 視為 1。
    pub max_keys_per_entity: usize,
    /// 每個 key 最多取幾筆 entry。夾在 1..=`REFERENCE_FIND_LIMIT_MAX`。
    pub max_entries_per_key: u32,
    /// 每個 Entity 最多保留幾筆不同的 entry。小於 1 視為 1。
    pub max_entries_total: usize,
    /// 每次呼叫最多做幾次 `find_entity_by_normalized_name`。
    pub max_name_lookups: usize,
    /// 每次呼叫最多考慮幾個對象 Entity（依 id 升序取前幾個）。
    pub max_candidates: usize,
}

impl Default for ReferenceListConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            entity_types: vec![
                EntityType::Organization,
                EntityType::ThreatActor,
                EntityType::Person,
            ],
            max_keys_per_entity: 8,
            max_entries_per_key: 10,
            max_entries_total: 16,
            max_name_lookups: 64,
            max_candidates: 32,
        }
    }
}

/// [`parse_reference_list_entity_types`] 的錯誤。
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReferenceListConfigError {
    #[error(
        "`resolver.reference_list.entity_types` 含有不認識的型別：{unknown:?}。\
         請改成 EntityType 的 snake_case 名稱（例如 organization、threat_actor、person）"
    )]
    UnknownEntityTypes { unknown: Vec<String> },
}

/// 把設定檔的型別字串（`EntityType` 的 serde snake_case 名稱）解析成型別，重複的只留一個。
///
/// 只要有一個不認識就整個回錯、列出全部不認識的字串——靜默略過會讓打錯字的型別
/// 永遠不查名單而且沒有任何訊息。前後空白會去掉；大小寫**不**折疊。
pub fn parse_reference_list_entity_types<S: AsRef<str>>(
    names: &[S],
) -> Result<Vec<EntityType>, ReferenceListConfigError> {
    let mut out = Vec::new();
    let mut unknown = Vec::new();
    for name in names {
        let name = name.as_ref().trim();
        match serde_json::from_value::<EntityType>(Value::String(name.to_string())) {
            Ok(t) => {
                if !out.contains(&t) {
                    out.push(t);
                }
            }
            Err(_) => unknown.push(name.to_string()),
        }
    }
    if unknown.is_empty() {
        Ok(out)
    } else {
        Err(ReferenceListConfigError::UnknownEntityTypes { unknown })
    }
}

/// 一次 [`check_reference_list`] 的計數。欄位都是「這次呼叫要加到指標上的量」。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReferenceListStats {
    /// 真的跑了名單比對：1；被停用或被跳過：0。
    pub runs: u64,
    /// 傳入的 Entity 命中幾筆不同的名單 entry（過時版本不算）。
    pub entry_hits: u64,
    /// 組出幾筆候選。
    pub candidates: u64,
    /// 其中幾筆是歧義候選（分數 [`REFERENCE_LIST_AMBIGUOUS_SCORE`]）。
    pub ambiguous: u64,
    /// 因 `key_normalizer` 過時而丟掉的命中數（同一個 key 重複查詢只算一次）。
    pub stale_skipped: u64,
    /// 任何一個上限生效：1。
    pub truncated: u64,
    /// Entity 的型別不在 `entity_types` 內而跳過：1。
    pub skipped_type: u64,
    /// Entity 已被合併（`merged_into` 有值）而跳過：1。
    pub skipped_merged: u64,
    /// 用別名查到了 Entity，但它的名稱算出來的 key 和該別名的 key 不同而丟掉的次數。
    pub guard_rejected: u64,
    /// 實際呼叫 `find_entity_by_normalized_name` 的次數。
    pub name_lookups: u64,
    /// 實際呼叫 `find_entries_by_normalized_key` 的次數（同一個 key 有快取）。
    pub list_lookups: u64,
}

/// [`check_reference_list`] 的結果：候選（尚未寫入）與計數。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ReferenceListOutcome {
    /// 依對象 Entity 的 id 升序。
    pub candidates: Vec<ResolutionCandidate>,
    pub stats: ReferenceListStats,
}

/// Entity 的一個名稱（本名或別名）與它的名單 key。
struct KeyedName {
    key: String,
    text: String,
}

/// 某個 Entity 對某筆 entry 的命中方式。
#[derive(Clone)]
struct SideEntry {
    /// Entity 這邊命中的名稱原文。
    matched_alias: String,
    key: String,
    /// 這個 key 在**同一份名單**裡對到的全部 entry（external_id，升序）。超過一筆就是歧義。
    entries_for_key: Vec<String>,
}

/// 某個 Entity 命中的全部 entry。
#[derive(Default)]
struct Side {
    by_entry: HashMap<Uuid, SideEntry>,
    /// 不同的 entry，依發現順序（key 順序 → 名單名稱 → external_id）。
    order: Vec<ReferenceMatch>,
}

struct Hit {
    list: String,
    list_version: String,
    list_version_id: Uuid,
    entry_external_id: String,
    entry_canonical_name: String,
    entry_entity_type: EntityType,
    mine: SideEntry,
    theirs: SideEntry,
}

impl Hit {
    fn ambiguous(&self) -> bool {
        self.mine.entries_for_key.len() > 1 || self.theirs.entries_for_key.len() > 1
    }
}

/// 一次呼叫的狀態：名單查詢快取、計數、是否截斷。
struct Run<'a, L: ?Sized> {
    lists: &'a L,
    cfg: &'a ReferenceListConfig,
    entity_type: EntityType,
    cache: HashMap<String, Vec<ReferenceMatch>>,
    stats: ReferenceListStats,
    truncated: bool,
}

impl<L: ReferenceListStore + ?Sized> Run<'_, L> {
    /// 查一個 key（嚴格同型別），丟掉過時版本的命中。同一個 key 只查一次。
    async fn find(&mut self, key: &str) -> Result<Vec<ReferenceMatch>, ResolverError> {
        if let Some(hit) = self.cache.get(key) {
            return Ok(hit.clone());
        }
        let limit = self
            .cfg
            .max_entries_per_key
            .clamp(1, REFERENCE_FIND_LIMIT_MAX);
        self.stats.list_lookups += 1;
        let raw = self
            .lists
            .find_entries_by_normalized_key(key, Some(self.entity_type), limit)
            .await?;
        // 拿滿了就當作可能還有：寧可多標一次截斷，不要靜默少看。
        if raw.len() >= limit as usize {
            self.truncated = true;
        }
        let mut fresh = Vec::with_capacity(raw.len());
        let mut stale = 0_u64;
        for m in raw {
            if m.version.key_normalizer != KEY_NORMALIZER_VERSION {
                stale += 1;
                continue;
            }
            // store 已依型別過濾；這裡再擋一次，跨型別候選 approve 一定失敗（merge 拒絕跨型別）。
            if m.entry.entity_type != self.entity_type {
                continue;
            }
            fresh.push(m);
        }
        if stale > 0 {
            self.stats.stale_skipped += stale;
            debug!(
                key,
                stale,
                current = KEY_NORMALIZER_VERSION,
                "名單版本的 key_normalizer 過時，這些命中不採用；請重算該名單的 key"
            );
        }
        self.cache.insert(key.to_string(), fresh.clone());
        Ok(fresh)
    }

    /// Entity 的 key 集合：本名在前、別名依 store 回傳順序；去空、去過長、去重、截到上限。
    async fn keys<S: RelationalStore>(
        &mut self,
        store: &S,
        entity: &Entity,
    ) -> Result<Vec<KeyedName>, ResolverError> {
        let max_keys = self.cfg.max_keys_per_entity.max(1);
        let mut texts = vec![entity.name.clone()];
        // 多拿一筆（上限 max_keys 而非 max_keys-1），才分得出「剛好用完」和「被截掉」。
        let alias_limit = max_keys.min(ALIAS_LIST_LIMIT_MAX);
        let limit = u32::try_from(alias_limit).unwrap_or(100);
        let aliases = store
            .list_entity_aliases_by_entity(entity.id, limit)
            .await?;
        texts.extend(aliases.into_iter().map(|a| a.alias));

        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for text in texts {
            let key = normalize_key(&text);
            if key.is_empty() || key.chars().count() > KEY_CHARS_MAX || !seen.insert(key.clone()) {
                continue;
            }
            if out.len() >= max_keys {
                self.truncated = true;
                break;
            }
            out.push(KeyedName { key, text });
        }
        Ok(out)
    }

    /// 用一組 key 查名單，整理成「命中哪些 entry、各自怎麼命中」。
    async fn side(&mut self, keys: &[KeyedName]) -> Result<Side, ResolverError> {
        let max_total = self.cfg.max_entries_total.max(1);
        let mut side = Side::default();
        for k in keys {
            let matches = self.find(&k.key).await?;
            let mut per_list: HashMap<Uuid, Vec<String>> = HashMap::new();
            for m in &matches {
                per_list
                    .entry(m.list.id)
                    .or_default()
                    .push(m.entry.external_id.clone());
            }
            for ids in per_list.values_mut() {
                ids.sort();
            }
            for m in matches {
                if side.by_entry.contains_key(&m.entry.id) {
                    continue;
                }
                if side.order.len() >= max_total {
                    self.truncated = true;
                    break;
                }
                side.by_entry.insert(
                    m.entry.id,
                    SideEntry {
                        matched_alias: k.text.clone(),
                        key: k.key.clone(),
                        entries_for_key: per_list.get(&m.list.id).cloned().unwrap_or_default(),
                    },
                );
                side.order.push(m);
            }
        }
        Ok(side)
    }
}

/// 名單別名原文 → 要拿去查 `entities.normalized_name` 的寫法（1 或 2 個）。
///
/// 第二個先過 `fold_for_scan`（全形轉半形、單字元 t2s），讓繁體名單別名找得到以簡體或全形
/// 命名的 Entity。反方向（簡體名單別名、繁體 Entity）**沒有**對應的寫法——沒有 s2t 表。
fn lookup_names(alias: &str) -> Vec<String> {
    let direct = normalize_person_or_org(alias);
    let folded = normalize_person_or_org(&fold_for_scan(alias));
    if folded == direct {
        vec![direct]
    } else {
        vec![direct, folded]
    }
}

/// ADR-018「reference_list」：這個 Entity 與哪些同型別 Entity 在名單裡對到同一筆 entry。
///
/// * `cfg.enabled = false`、Entity 已被合併、型別不在 `cfg.entity_types` 內 → 回空（見計數）。
/// * 嚴格同型別：Entity、名單 entry、對象 Entity 三者型別必須相同。
/// * 同一對的所有命中合成一筆候選；多份名單都命中時取最高分、**不累加**。
/// * 任何 storage 錯誤往上傳播，由呼叫端決定要不要降級。
///
/// `name_lexicon` 的 t2s 表在第一次算 key 時載入，載入失敗會 **panic**；服務啟動時必須先呼叫
/// `name_lexicon::init()` 並處理錯誤。
pub async fn check_reference_list<S, L>(
    store: &S,
    lists: &L,
    entity: &Entity,
    cfg: &ReferenceListConfig,
) -> Result<ReferenceListOutcome, ResolverError>
where
    S: RelationalStore,
    L: ReferenceListStore + ?Sized,
{
    let mut outcome = ReferenceListOutcome::default();
    if !cfg.enabled {
        return Ok(outcome);
    }
    if entity.merged_into.is_some() {
        outcome.stats.skipped_merged = 1;
        return Ok(outcome);
    }
    if !cfg.entity_types.contains(&entity.entity_type) {
        outcome.stats.skipped_type = 1;
        return Ok(outcome);
    }

    let mut run = Run {
        lists,
        cfg,
        entity_type: entity.entity_type,
        cache: HashMap::new(),
        stats: ReferenceListStats {
            runs: 1,
            ..ReferenceListStats::default()
        },
        truncated: false,
    };

    // 1–2. 自己這一側命中的 entry。
    let own_keys = run.keys(store, entity).await?;
    let own = run.side(&own_keys).await?;
    run.stats.entry_hits = own.order.len() as u64;

    // 3. 從命中 entry 的別名原文找對象 Entity。BTreeMap：依 id 升序，截斷結果可重現。
    let mut others: BTreeMap<EntityId, Entity> = BTreeMap::new();
    let mut tried: HashSet<String> = HashSet::new();
    'entries: for m in &own.order {
        for alias in &m.aliases {
            for name in lookup_names(&alias.alias) {
                if name.is_empty() || name == entity.normalized_name || !tried.insert(name.clone())
                {
                    continue;
                }
                if run.stats.name_lookups >= cfg.max_name_lookups as u64 {
                    run.truncated = true;
                    break 'entries;
                }
                run.stats.name_lookups += 1;
                let Some(other) = store
                    .find_entity_by_normalized_name(entity.entity_type, &name)
                    .await?
                else {
                    continue;
                };
                if other.id == entity.id
                    || other.merged_into.is_some()
                    || other.entity_type != entity.entity_type
                {
                    continue;
                }
                // 防呆：對象是用別名原文的變體查到的，它的名稱算出來的 key 必須等於該別名的 key；
                // 不等代表兩套正規化在這個名稱上分岔了，不拿來當證據。
                if normalize_key(&other.name) != alias.normalized_key {
                    run.stats.guard_rejected += 1;
                    debug!(
                        entity_id = %entity.id,
                        other_id = %other.id,
                        alias = %alias.alias,
                        "用名單別名查到的 Entity，名稱的 key 與別名的 key 不同，略過"
                    );
                    continue;
                }
                others.entry(other.id).or_insert(other);
            }
        }
    }
    if others.len() > cfg.max_candidates {
        run.truncated = true;
    }

    // 4–5. 對象那一側也查名單，取兩邊共同的 entry。
    let mut pairs: Vec<(EntityId, Vec<Hit>)> = Vec::new();
    for other in others.values().take(cfg.max_candidates) {
        let other_keys = run.keys(store, other).await?;
        let theirs = run.side(&other_keys).await?;
        let mut hits: Vec<Hit> = own
            .order
            .iter()
            .filter_map(|m| {
                let mine = own.by_entry.get(&m.entry.id)?;
                let theirs = theirs.by_entry.get(&m.entry.id)?;
                Some(Hit {
                    list: m.list.name.clone(),
                    list_version: m.version.version.clone(),
                    list_version_id: m.version.id,
                    entry_external_id: m.entry.external_id.clone(),
                    entry_canonical_name: m.entry.canonical_name.clone(),
                    entry_entity_type: m.entry.entity_type,
                    mine: mine.clone(),
                    theirs: theirs.clone(),
                })
            })
            .collect();
        if hits.is_empty() {
            continue;
        }
        hits.sort_by(|a, b| {
            (a.list.as_str(), a.entry_external_id.as_str())
                .cmp(&(b.list.as_str(), b.entry_external_id.as_str()))
        });
        pairs.push((other.id, hits));
    }

    // 6. 組候選。截斷旗標要等全部查完才定案，所以放到最後才寫 evidence。
    if pairs.iter().any(|(_, hits)| hits.len() > EVIDENCE_HITS_MAX) {
        run.truncated = true;
    }
    for (other_id, hits) in pairs {
        let candidate = build_candidate(entity.id, other_id, &hits, run.truncated);
        if candidate.score < REFERENCE_LIST_SCORE {
            run.stats.ambiguous += 1;
        }
        outcome.candidates.push(candidate);
    }
    run.stats.candidates = outcome.candidates.len() as u64;
    run.stats.truncated = u64::from(run.truncated);
    outcome.stats = run.stats;
    Ok(outcome)
}

fn side_json(side: &SideEntry) -> Value {
    json!({
        "matched_alias": side.matched_alias,
        "key": side.key,
        "entries_for_key": side.entries_for_key,
    })
}

/// `hits` 必須非空、已依（list, external_id）排序。`run_truncated` 是**整次呼叫**的截斷旗標
/// （含 hits 超過上限），同一次呼叫的每筆候選都相同。
///
/// evidence 用 a／b（id 小的是 a）而不是「呼叫方／對象」：resolve 會從兩邊各跑一次，
/// upsert 會刷新 evidence，依呼叫方向組的話內容會來回翻。
fn build_candidate(
    entity_id: EntityId,
    other_id: EntityId,
    hits: &[Hit],
    run_truncated: bool,
) -> ResolutionCandidate {
    let (entity_a_id, entity_b_id) = ResolutionCandidate::ordered_pair(entity_id, other_id);
    let entity_is_a = entity_a_id == entity_id;
    // 分數看**全部**命中（不是截斷後的前幾筆）：有任何一筆不歧義就是強證據。
    let all_ambiguous = hits.iter().all(Hit::ambiguous);
    let score = if all_ambiguous {
        REFERENCE_LIST_AMBIGUOUS_SCORE
    } else {
        REFERENCE_LIST_SCORE
    };
    let hits_json: Vec<Value> = hits
        .iter()
        .take(EVIDENCE_HITS_MAX)
        .map(|h| {
            let (a, b) = if entity_is_a {
                (&h.mine, &h.theirs)
            } else {
                (&h.theirs, &h.mine)
            };
            json!({
                "list": h.list,
                "list_version": h.list_version,
                "list_version_id": h.list_version_id,
                "entry_external_id": h.entry_external_id,
                "entry_canonical_name": h.entry_canonical_name,
                "entry_entity_type": h.entry_entity_type,
                "ambiguous": h.ambiguous(),
                "entity_a": side_json(a),
                "entity_b": side_json(b),
            })
        })
        .collect();
    ResolutionCandidate {
        id: Uuid::now_v7(),
        entity_a_id,
        entity_b_id,
        score,
        method: METHOD_REFERENCE_LIST.to_string(),
        evidence: json!({
            "schema": EVIDENCE_SCHEMA,
            "method": METHOD_REFERENCE_LIST,
            "stage": METHOD_REFERENCE_LIST,
            "egress": "none",
            "key_normalizer": KEY_NORMALIZER_VERSION,
            "ambiguous": all_ambiguous,
            "truncated": run_truncated,
            "hits": hits_json,
        }),
        status: ResolutionStatus::Pending,
        created_at: Utc::now(),
        reviewed_at: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use async_trait::async_trait;
    use chrono::{TimeZone, Utc};
    use core_model::EntityAlias;
    use storage_core::mock::MockReferenceListStore;
    use storage_core::{
        ActivateReport, ImportReport, ReferenceAlias, ReferenceAliasInput, ReferenceEntryInput,
        ReferenceListInfo, ReferenceListMeta, ReferenceListVersion, ReferenceVersionMeta,
        StorageError,
    };

    use crate::test_support::MemoryStore;

    const ATTACK: &str = "mitre-attack-enterprise";

    fn ts() -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 9, 8, 0, 0).unwrap()
    }

    /// `normalized_name` 用生產端同一支函式算，測試才量得到「別名原文查不查得到 Entity」。
    fn entity(id: u128, entity_type: EntityType, name: &str) -> Entity {
        Entity {
            id: Uuid::from_u128(id),
            entity_type,
            name: name.into(),
            normalized_name: normalize_person_or_org(name),
            description: None,
            confidence: 1.0,
            first_seen: ts(),
            last_seen: ts(),
            merged_into: None,
            attributes: json!({}),
        }
    }

    fn actor(id: u128, name: &str) -> Entity {
        entity(id, EntityType::ThreatActor, name)
    }

    fn entity_alias(entity_id: EntityId, text: &str) -> EntityAlias {
        EntityAlias {
            id: Uuid::now_v7(),
            entity_id,
            alias: text.into(),
            alias_type: "name".into(),
            source_id: None,
            confidence: 0.9,
            first_seen: ts(),
            last_seen: ts(),
        }
    }

    fn entry(external_id: &str, entity_type: EntityType, aliases: &[&str]) -> ReferenceEntryInput {
        ReferenceEntryInput {
            external_id: external_id.into(),
            entity_type,
            canonical_name: aliases[0].into(),
            aliases: aliases
                .iter()
                .map(|a| ReferenceAliasInput::new(a, None))
                .collect(),
        }
    }

    fn group(external_id: &str, aliases: &[&str]) -> ReferenceEntryInput {
        entry(external_id, EntityType::ThreatActor, aliases)
    }

    async fn import(lists: &MockReferenceListStore, name: &str, entries: &[ReferenceEntryInput]) {
        let report = lists
            .import_version(
                &ReferenceListMeta {
                    name: name.into(),
                    source_url: "https://example.invalid/list".into(),
                    license: "test".into(),
                    attribution: "test".into(),
                },
                &ReferenceVersionMeta {
                    version: "20.1".into(),
                    fetched_at: ts(),
                    source_sha256: "a".repeat(64),
                    imported_by: "unit-test".into(),
                },
                entries,
            )
            .await
            .expect("匯入名單");
        assert_eq!(report.entry_count, entries.len() as u64, "名單真的有種進去");
    }

    /// ATT&CK 的實際歧義形狀：`thrip` 是 G0030 的別名，也是 G0076 的名稱。
    async fn attack_lists() -> MockReferenceListStore {
        let lists = MockReferenceListStore::new();
        import(
            &lists,
            ATTACK,
            &[
                group("G0007", &["APT28", "Fancy Bear", "Sofacy", "STRONTIUM"]),
                group("G0030", &["Lotus Blossom", "DRAGONFISH", "Thrip"]),
                group("G0032", &["Lazarus Group", "HIDDEN COBRA"]),
                group("G0076", &["Thrip"]),
            ],
        )
        .await;
        lists
    }

    fn store_with(entities: &[&Entity]) -> MemoryStore {
        let store = MemoryStore::new();
        for e in entities {
            store.seed((*e).clone());
        }
        store
    }

    async fn check(
        store: &MemoryStore,
        lists: &MockReferenceListStore,
        entity: &Entity,
    ) -> ReferenceListOutcome {
        check_reference_list(store, lists, entity, &ReferenceListConfig::default())
            .await
            .expect("check_reference_list")
    }

    // 計畫 §8 案例 1。
    #[tokio::test]
    async fn apt28_and_fancy_bear_share_one_entry_score_080() {
        // 重複呼叫 init 是安全的（LazyLock 只載入一次）；測試不呼叫也可以，第一次算 key 時會載入。
        name_lexicon::init().expect("t2s 表");
        name_lexicon::init().expect("重複呼叫 init 不出錯");

        let lists = attack_lists().await;
        let apt28 = actor(1, "APT28");
        let bear = actor(2, "Fancy Bear");
        let store = store_with(&[&apt28, &bear]);

        let out = check(&store, &lists, &apt28).await;
        assert_eq!(out.candidates.len(), 1);
        let c = &out.candidates[0];
        assert_eq!((c.entity_a_id, c.entity_b_id), (apt28.id, bear.id));
        assert_eq!(c.method, "reference_list");
        assert_eq!(c.status, ResolutionStatus::Pending);
        assert!((c.score - REFERENCE_LIST_SCORE).abs() < f64::EPSILON);

        let ev = &c.evidence;
        assert_eq!(ev["schema"], "resolution-evidence/v1");
        assert_eq!(ev["method"], "reference_list");
        assert_eq!(ev["stage"], "reference_list");
        assert_eq!(ev["egress"], "none");
        assert_eq!(ev["key_normalizer"], KEY_NORMALIZER_VERSION);
        assert_eq!(ev["ambiguous"], false);
        assert_eq!(ev["truncated"], false);
        let hits = ev["hits"].as_array().expect("hits 是陣列");
        assert_eq!(hits.len(), 1);
        let hit = &hits[0];
        assert_eq!(hit["list"], ATTACK);
        assert_eq!(hit["list_version"], "20.1");
        assert!(
            Uuid::parse_str(hit["list_version_id"].as_str().expect("字串")).is_ok(),
            "list_version_id 是 uuid"
        );
        assert_eq!(hit["entry_external_id"], "G0007");
        assert_eq!(hit["entry_canonical_name"], "APT28");
        assert_eq!(hit["entry_entity_type"], "threat_actor");
        assert_eq!(hit["ambiguous"], false);
        assert_eq!(
            hit["entity_a"],
            json!({"matched_alias": "APT28", "key": "apt28", "entries_for_key": ["G0007"]})
        );
        assert_eq!(
            hit["entity_b"],
            json!({"matched_alias": "Fancy Bear", "key": "fancybear", "entries_for_key": ["G0007"]})
        );

        assert_eq!(
            out.stats,
            ReferenceListStats {
                runs: 1,
                entry_hits: 1,
                candidates: 1,
                // G0007 四個別名，扣掉自己的 `apt28` 剩三個要查。
                name_lookups: 3,
                // `apt28` 與 `fancybear` 各查一次。
                list_lookups: 2,
                ..ReferenceListStats::default()
            }
        );

        // 從另一邊跑：a／b 不跟著呼叫方向翻，evidence 完全相同。
        let reverse = check(&store, &lists, &bear).await;
        assert_eq!(reverse.candidates.len(), 1);
        let r = &reverse.candidates[0];
        assert_eq!((r.entity_a_id, r.entity_b_id), (apt28.id, bear.id));
        assert_eq!(r.evidence, c.evidence);
        assert!((r.score - c.score).abs() < f64::EPSILON);
    }

    // 計畫 §8 案例 2。
    #[tokio::test]
    async fn thrip_key_hits_two_entries_is_ambiguous_score_045() {
        let lists = attack_lists().await;
        let lotus = actor(1, "Lotus Blossom");
        let thrip = actor(2, "Thrip");
        let store = store_with(&[&lotus, &thrip]);

        for from in [&lotus, &thrip] {
            let out = check(&store, &lists, from).await;
            assert_eq!(out.candidates.len(), 1, "從 {} 出發", from.name);
            let c = &out.candidates[0];
            assert_eq!((c.entity_a_id, c.entity_b_id), (lotus.id, thrip.id));
            assert!((c.score - REFERENCE_LIST_AMBIGUOUS_SCORE).abs() < f64::EPSILON);
            assert_eq!(c.evidence["ambiguous"], true);
            let hits = c.evidence["hits"].as_array().expect("hits");
            assert_eq!(hits.len(), 1, "只有 G0030 是兩邊共同的 entry");
            assert_eq!(hits[0]["entry_external_id"], "G0030");
            assert_eq!(hits[0]["ambiguous"], true);
            assert_eq!(hits[0]["entity_a"]["entries_for_key"], json!(["G0030"]));
            assert_eq!(
                hits[0]["entity_b"]["entries_for_key"],
                json!(["G0030", "G0076"]),
                "歧義的兩筆 entry 都要列出"
            );
            assert_eq!(out.stats.ambiguous, 1);
            assert_eq!(out.stats.candidates, 1);
        }
        assert_eq!(
            check(&store, &lists, &lotus).await.candidates[0].evidence,
            check(&store, &lists, &thrip).await.candidates[0].evidence,
            "兩個方向的 evidence 相同"
        );
    }

    // 計畫 §8 案例 3。
    #[tokio::test]
    async fn names_in_different_entries_produce_no_candidate() {
        let lists = attack_lists().await;
        let apt28 = actor(1, "APT28");
        let lazarus = actor(2, "Lazarus Group");
        let store = store_with(&[&apt28, &lazarus]);

        for from in [&apt28, &lazarus] {
            let out = check(&store, &lists, from).await;
            assert!(out.candidates.is_empty(), "從 {} 出發", from.name);
            assert_eq!(out.stats.runs, 1);
            assert_eq!(out.stats.entry_hits, 1, "各自命中自己的 entry");
            assert!(out.stats.name_lookups > 0, "真的有去找對象，只是找不到");
        }
    }

    // 計畫 §8 案例 4。
    #[tokio::test]
    async fn type_mismatch_produces_no_candidate() {
        let lists = attack_lists().await;
        // 名單是 threat_actor；Entity 是 organization（型別在設定內，但 entry 型別不符）。
        let apt28 = entity(1, EntityType::Organization, "APT28");
        let bear = entity(2, EntityType::Organization, "Fancy Bear");
        // 同名的 threat_actor 也在：不可以被跨型別配上。
        let actor_bear = actor(3, "Fancy Bear");
        let store = store_with(&[&apt28, &bear, &actor_bear]);

        let out = check(&store, &lists, &apt28).await;
        assert!(out.candidates.is_empty());
        assert_eq!(out.stats.runs, 1);
        assert_eq!(out.stats.entry_hits, 0);
        assert_eq!(out.stats.name_lookups, 0);

        // 型別不在設定內：完全不查名單。
        let malware = entity(4, EntityType::Malware, "APT28");
        let out = check(&store, &lists, &malware).await;
        assert!(out.candidates.is_empty());
        assert_eq!(
            out.stats,
            ReferenceListStats {
                skipped_type: 1,
                ..ReferenceListStats::default()
            }
        );
    }

    // 計畫 §8 案例 5。
    #[tokio::test]
    async fn self_and_merged_entities_are_skipped() {
        let lists = attack_lists().await;
        let apt28 = actor(1, "APT28");
        let mut bear = actor(2, "Fancy Bear");
        bear.merged_into = Some(apt28.id);
        let store = store_with(&[&apt28, &bear]);

        // 對象已被合併 → 不配；自己的名稱也在名單別名裡 → 不對自己產生候選。
        let out = check(&store, &lists, &apt28).await;
        assert!(out.candidates.is_empty());
        assert_eq!(out.stats.entry_hits, 1);
        assert_eq!(out.stats.name_lookups, 3, "有查到已合併的對象，只是丟掉");

        // 自己已被合併 → 整個跳過，不查名單。
        let out = check(&store, &lists, &bear).await;
        assert!(out.candidates.is_empty());
        assert_eq!(
            out.stats,
            ReferenceListStats {
                skipped_merged: 1,
                ..ReferenceListStats::default()
            }
        );
    }

    // 計畫 §8 案例 6。
    #[tokio::test]
    async fn traditional_alias_finds_simplified_entity_via_fold_for_scan() {
        let lists = MockReferenceListStore::new();
        import(
            &lists,
            "tw-gov-agencies",
            &[entry(
                "A21000000A",
                EntityType::Organization,
                &["國家發展委員會", "國發會"],
            )],
        )
        .await;
        let short = entity(1, EntityType::Organization, "國發會");
        let simplified = entity(2, EntityType::Organization, "国家发展委员会");
        let store = store_with(&[&short, &simplified]);
        assert_ne!(
            normalize_person_or_org("國家發展委員會"),
            simplified.normalized_name,
            "前提：別名原文直接正規化查不到簡體 Entity，要靠 fold_for_scan 那一組"
        );

        let out = check(&store, &lists, &short).await;
        assert_eq!(out.candidates.len(), 1);
        let c = &out.candidates[0];
        assert_eq!((c.entity_a_id, c.entity_b_id), (short.id, simplified.id));
        assert!((c.score - REFERENCE_LIST_SCORE).abs() < f64::EPSILON);
        let hit = &c.evidence["hits"][0];
        assert_eq!(hit["entity_b"]["matched_alias"], "国家发展委员会");
        assert_eq!(hit["entity_b"]["key"], "国家发展委员会");
        // 防呆檢查在 fold_for_scan 那一組下成立：沒有任何一筆被它丟掉。
        assert_eq!(out.stats.guard_rejected, 0);

        // 反方向：簡體 Entity 的 key 命中 entry，再用別名原文 `國發會` 找到另一個。
        let reverse = check(&store, &lists, &simplified).await;
        assert_eq!(reverse.candidates.len(), 1);
        assert_eq!(reverse.candidates[0].evidence, c.evidence);
        assert_eq!(reverse.stats.guard_rejected, 0);
    }

    /// 防呆檢查的前提：別名原文的兩種查詢寫法，算出來的 key 都等於別名自己的 key。
    /// 這是樣本上的實測，不是對所有字串的證明（`fold_for_scan` 與 `normalize_key` 的 t2s 粒度不同）。
    #[test]
    fn lookup_names_keep_the_alias_key() {
        for alias in [
            "國家發展委員會",
            "中華人民共和國外交部",
            "ＡＰＴ２８",
            "Fancy\u{3000}Bear",
            "TWCERT/CC",
            "İstanbul Group",
            "乾坤科技",
            "瞭解基金會",
            "頭髮與發展研究院",
            "臺灣積體電路製造",
            "APT 28",
        ] {
            let key = normalize_key(alias);
            let names = lookup_names(alias);
            assert!(!names.is_empty());
            for name in names {
                assert_eq!(normalize_key(&name), key, "別名 `{alias}` 的寫法 `{name}`");
            }
        }
        assert_eq!(
            lookup_names("國家發展委員會"),
            vec!["國家發展委員會", "国家发展委员会"]
        );
        assert_eq!(lookup_names("Fancy Bear"), vec!["fancy bear"]);
    }

    /// 防呆檢查真的會擋：`normalized_name` 等於別名寫法、但 `name` 算出來的 key 不同的 Entity
    /// （兩個欄位不一致的髒資料）不拿來當證據，並計數。
    #[tokio::test]
    async fn guard_rejects_entity_whose_name_key_differs_from_alias_key() {
        let lists = attack_lists().await;
        let apt28 = actor(1, "APT28");
        let mut dirty = actor(2, "Completely Different");
        dirty.normalized_name = "fancy bear".into();
        let store = store_with(&[&apt28, &dirty]);

        let out = check(&store, &lists, &apt28).await;
        assert!(out.candidates.is_empty());
        assert_eq!(out.stats.guard_rejected, 1);
    }

    /// 把回傳的 `key_normalizer` 改成舊版——mock 匯入時寫死目前版本，沒有別的辦法造過時資料。
    struct StaleLists(MockReferenceListStore);

    #[async_trait]
    impl ReferenceListStore for StaleLists {
        async fn import_version(
            &self,
            list: &ReferenceListMeta,
            version: &ReferenceVersionMeta,
            entries: &[ReferenceEntryInput],
        ) -> Result<ImportReport, StorageError> {
            self.0.import_version(list, version, entries).await
        }
        async fn activate_version(
            &self,
            list_name: &str,
            version: &str,
        ) -> Result<ActivateReport, StorageError> {
            self.0.activate_version(list_name, version).await
        }
        async fn find_entries_by_normalized_key(
            &self,
            key: &str,
            entity_type: Option<EntityType>,
            limit: u32,
        ) -> Result<Vec<ReferenceMatch>, StorageError> {
            let mut out = self
                .0
                .find_entries_by_normalized_key(key, entity_type, limit)
                .await?;
            for m in &mut out {
                m.version.key_normalizer = "name-lexicon-key/0".into();
            }
            Ok(out)
        }
        async fn list_reference_lists(&self) -> Result<Vec<ReferenceListInfo>, StorageError> {
            self.0.list_reference_lists().await
        }
        async fn list_reference_versions(
            &self,
            list_name: &str,
            limit: u32,
        ) -> Result<Vec<ReferenceListVersion>, StorageError> {
            self.0.list_reference_versions(list_name, limit).await
        }
        async fn get_entry_aliases(
            &self,
            entry_id: Uuid,
            limit: u32,
        ) -> Result<Vec<ReferenceAlias>, StorageError> {
            self.0.get_entry_aliases(entry_id, limit).await
        }
    }

    // 計畫 §8 案例 7。
    #[tokio::test]
    async fn stale_key_normalizer_is_skipped_and_counted() {
        let fresh = attack_lists().await;
        let apt28 = actor(1, "APT28");
        let bear = actor(2, "Fancy Bear");
        let store = store_with(&[&apt28, &bear]);
        assert_eq!(
            check(&store, &fresh, &apt28).await.candidates.len(),
            1,
            "對照組：同一份資料在版本不過時的情況下有候選"
        );

        let stale = StaleLists(fresh);
        let out = check_reference_list(&store, &stale, &apt28, &ReferenceListConfig::default())
            .await
            .expect("check");
        assert!(out.candidates.is_empty());
        assert_eq!(out.stats.runs, 1);
        assert_eq!(
            out.stats.stale_skipped, 1,
            "`apt28` 命中 G0007 一筆，被丟掉"
        );
        assert_eq!(out.stats.entry_hits, 0);
        assert_eq!(out.stats.name_lookups, 0);

        // 也接受 trait object（第 2 步會以 Arc<dyn ReferenceListStore> 注入）。
        let dynamic: &dyn ReferenceListStore = &stale;
        let out = check_reference_list(&store, dynamic, &apt28, &ReferenceListConfig::default())
            .await
            .expect("check");
        assert_eq!(out.stats.stale_skipped, 1);
    }

    // 計畫 §8 案例 8：每個上限各自生效，並設 truncated。
    #[tokio::test]
    async fn limit_max_name_lookups() {
        let lists = attack_lists().await;
        let apt28 = actor(1, "APT28");
        // key 升序下 `fancybear` 排第一，`strontium` 排最後。
        let strontium = actor(2, "STRONTIUM");
        let store = store_with(&[&apt28, &strontium]);
        let cfg = ReferenceListConfig {
            max_name_lookups: 1,
            ..ReferenceListConfig::default()
        };
        let out = check_reference_list(&store, &lists, &apt28, &cfg)
            .await
            .expect("check");
        assert_eq!(out.stats.name_lookups, 1);
        assert_eq!(out.stats.truncated, 1);
        assert!(out.candidates.is_empty(), "輪不到 `strontium` 就停了");

        let out = check(&store, &lists, &apt28).await;
        assert_eq!(out.candidates.len(), 1, "對照組：預設上限下找得到");
        assert_eq!(out.stats.truncated, 0);
    }

    #[tokio::test]
    async fn limit_max_candidates_keeps_lowest_ids() {
        let lists = attack_lists().await;
        let apt28 = actor(9, "APT28");
        let bear = actor(3, "Fancy Bear");
        let sofacy = actor(2, "Sofacy");
        let strontium = actor(1, "STRONTIUM");
        let store = store_with(&[&apt28, &bear, &sofacy, &strontium]);
        let cfg = ReferenceListConfig {
            max_candidates: 2,
            ..ReferenceListConfig::default()
        };
        let out = check_reference_list(&store, &lists, &apt28, &cfg)
            .await
            .expect("check");
        let others: Vec<EntityId> = out.candidates.iter().map(|c| c.entity_a_id).collect();
        assert_eq!(others, vec![strontium.id, sofacy.id], "依 id 升序取前兩個");
        assert_eq!(out.stats.candidates, 2);
        assert_eq!(out.stats.truncated, 1);
        for c in &out.candidates {
            assert_eq!(c.evidence["truncated"], true);
            assert_eq!(c.entity_b_id, apt28.id);
        }
    }

    #[tokio::test]
    async fn limit_max_keys_per_entity_and_alias_keys() {
        let lists = attack_lists().await;
        // 本名不在名單裡，靠 Entity 自己的別名 `APT28` 命中。
        let unit = actor(1, "Unit 26165");
        let bear = actor(2, "Fancy Bear");
        let store = store_with(&[&unit, &bear]);
        store.seed_alias(entity_alias(unit.id, "APT28"));

        let out = check(&store, &lists, &unit).await;
        assert_eq!(out.candidates.len(), 1);
        assert_eq!(
            out.candidates[0].evidence["hits"][0]["entity_a"],
            json!({"matched_alias": "APT28", "key": "apt28", "entries_for_key": ["G0007"]}),
            "evidence 記的是 Entity 這邊命中的別名"
        );
        assert_eq!(out.stats.truncated, 0);

        let cfg = ReferenceListConfig {
            max_keys_per_entity: 1,
            ..ReferenceListConfig::default()
        };
        let out = check_reference_list(&store, &lists, &unit, &cfg)
            .await
            .expect("check");
        assert!(out.candidates.is_empty(), "只剩本名一個 key，別名被截掉");
        assert_eq!(out.stats.list_lookups, 1);
        assert_eq!(out.stats.entry_hits, 0);
        assert_eq!(out.stats.truncated, 1);
    }

    #[tokio::test]
    async fn limit_max_entries_per_key_and_total() {
        let lists = attack_lists().await;
        let thrip = actor(1, "Thrip");
        let store = store_with(&[&thrip]);

        let out = check(&store, &lists, &thrip).await;
        assert_eq!(
            out.stats.entry_hits, 2,
            "對照組：`thrip` 命中 G0030 與 G0076"
        );
        assert_eq!(out.stats.truncated, 0);

        let cfg = ReferenceListConfig {
            max_entries_per_key: 1,
            ..ReferenceListConfig::default()
        };
        let out = check_reference_list(&store, &lists, &thrip, &cfg)
            .await
            .expect("check");
        assert_eq!(out.stats.entry_hits, 1);
        assert_eq!(out.stats.truncated, 1);

        let cfg = ReferenceListConfig {
            max_entries_total: 1,
            ..ReferenceListConfig::default()
        };
        let out = check_reference_list(&store, &lists, &thrip, &cfg)
            .await
            .expect("check");
        assert_eq!(out.stats.entry_hits, 1);
        assert_eq!(out.stats.truncated, 1);
    }

    #[tokio::test]
    async fn limit_evidence_hits_capped_at_eight_and_sorted() {
        let lists = MockReferenceListStore::new();
        // 倒著匯入，確認 hits 的順序來自排序而不是匯入順序。
        for i in (1..=9).rev() {
            import(
                &lists,
                &format!("list-{i}"),
                &[group("G0007", &["APT28", "Fancy Bear"])],
            )
            .await;
        }
        let apt28 = actor(1, "APT28");
        let bear = actor(2, "Fancy Bear");
        let store = store_with(&[&apt28, &bear]);

        let out = check(&store, &lists, &apt28).await;
        assert_eq!(out.stats.entry_hits, 9);
        assert_eq!(out.candidates.len(), 1, "九份名單命中同一對，只有一筆候選");
        let c = &out.candidates[0];
        assert!(
            (c.score - REFERENCE_LIST_SCORE).abs() < f64::EPSILON,
            "多份名單命中取最高分，不累加"
        );
        let names: Vec<&str> = c.evidence["hits"]
            .as_array()
            .expect("hits")
            .iter()
            .map(|h| h["list"].as_str().expect("list"))
            .collect();
        assert_eq!(
            names,
            vec![
                "list-1", "list-2", "list-3", "list-4", "list-5", "list-6", "list-7", "list-8"
            ]
        );
        assert_eq!(c.evidence["truncated"], true);
        assert_eq!(out.stats.truncated, 1);
    }

    // 計畫 §8 案例 10 的函式層部分（服務層的「沒注入」屬第 2 步）。
    #[tokio::test]
    async fn disabled_is_a_noop() {
        let lists = attack_lists().await;
        let apt28 = actor(1, "APT28");
        let bear = actor(2, "Fancy Bear");
        let store = store_with(&[&apt28, &bear]);
        let cfg = ReferenceListConfig {
            enabled: false,
            ..ReferenceListConfig::default()
        };
        let out = check_reference_list(&store, &lists, &apt28, &cfg)
            .await
            .expect("check");
        assert_eq!(out, ReferenceListOutcome::default());
    }

    // 計畫 §8 案例 12。
    #[test]
    fn scores_stay_below_auto_approval_thresholds() {
        // resolver 不依賴 core-config，這裡用它的預設值字面量（`default_auto_confirm_score` 0.95、
        // `default_llm_review_score` 0.70）；那兩個預設值改了，這支測試要跟著看。
        const DEFAULT_AUTO_CONFIRM_SCORE: f64 = 0.95;
        const DEFAULT_LLM_REVIEW_SCORE: f64 = 0.70;
        const { assert!(REFERENCE_LIST_SCORE < DEFAULT_AUTO_CONFIRM_SCORE) };
        const { assert!(REFERENCE_LIST_SCORE >= DEFAULT_LLM_REVIEW_SCORE) };
        const { assert!(REFERENCE_LIST_AMBIGUOUS_SCORE < DEFAULT_LLM_REVIEW_SCORE) };
        const { assert!(REFERENCE_LIST_AMBIGUOUS_SCORE < REFERENCE_LIST_SCORE) };
        assert_eq!(core_model::RESOLUTION_METHODS[10], METHOD_REFERENCE_LIST);
    }

    // 計畫 §8 案例 13 的純函式部分（「不認識就停用」的組裝屬第 2 步）。
    #[test]
    fn parse_entity_types_accepts_known_and_rejects_unknown() {
        assert_eq!(
            parse_reference_list_entity_types(&["organization", "threat_actor", "person"]),
            Ok(ReferenceListConfig::default().entity_types),
            "預設設定的三個字串解析出來就是預設型別"
        );
        assert_eq!(
            parse_reference_list_entity_types(&[" person ", "person"]),
            Ok(vec![EntityType::Person]),
            "去空白、去重"
        );
        assert_eq!(
            parse_reference_list_entity_types::<&str>(&[]),
            Ok(Vec::new())
        );
        let err =
            parse_reference_list_entity_types(&["organization", "ThreatActor", "orgnization"])
                .expect_err("不認識的要回錯");
        assert_eq!(
            err,
            ReferenceListConfigError::UnknownEntityTypes {
                unknown: vec!["ThreatActor".into(), "orgnization".into()],
            }
        );
        assert!(err.to_string().contains("orgnization"));
    }
}
