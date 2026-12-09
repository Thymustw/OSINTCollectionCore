//! 名單方法（ADR-018 M-c）的**組裝端**：設定檢查、指標名稱、名單版本過時檢查。
//!
//! core-api 與 stix-worker 共用這一份，不要兩邊各寫一份（比照
//! [`crate::vet_eligible_methods`]）。配對本身在 [`crate::reference_list`]，那邊不碰指標也不記
//! 啟動 log。
//!
//! # 指標
//!
//! `MetricsRegistry::inc` 不支援 label，所以每個計數一個名稱，全部以
//! `osint_resolver_reference_list_` 開頭、`_total` 結尾（清單見 [`reference_list_metric_names`]）。
//! registry 是**第一次加值才出現**在 `/metrics`；[`crate::ResolverService::with_reference_lists`]
//! 會先把全部名稱登錄成 0，所以：
//!
//! * `/metrics` 裡**沒有**這組名稱 → 名單方法沒接上或被停用；
//! * 有而且 `runs_total` 是 0 → 接上了，但還沒有任何 Entity 真的查過名單。

use std::fmt;
use std::sync::Arc;

use core_observability::MetricsRegistry;
use name_lexicon::KEY_NORMALIZER_VERSION;
use storage_core::{ReferenceListInfo, ReferenceListStore};
use tracing::{error, info, warn};

use crate::reference_list::{
    ReferenceListConfig, ReferenceListStats, parse_reference_list_entity_types,
};

/// 名單 store 的共用 handle。綁 capability，不綁特定後端（CLAUDE.md §13）。
pub type SharedReferenceListStore = Arc<dyn ReferenceListStore + Send + Sync>;

/// `check_reference_list` 回 `Err`（名單 store 或 canonical 查詢出錯）而被降級的次數。
pub const METRIC_REFERENCE_LIST_ERRORS: &str = "osint_resolver_reference_list_errors_total";

/// [`ReferenceListStats`] 每個欄位對應的指標名稱與這次要加的量。
///
/// 欄位用解構取出：`ReferenceListStats` 新增欄位時這裡會編譯失敗，強迫決定要不要出指標。
pub(crate) fn stat_counters(stats: &ReferenceListStats) -> [(&'static str, u64); 11] {
    let ReferenceListStats {
        runs,
        entry_hits,
        candidates,
        ambiguous,
        stale_skipped,
        truncated,
        skipped_type,
        skipped_merged,
        guard_rejected,
        name_lookups,
        list_lookups,
    } = *stats;
    [
        ("osint_resolver_reference_list_runs_total", runs),
        ("osint_resolver_reference_list_entry_hits_total", entry_hits),
        ("osint_resolver_reference_list_candidates_total", candidates),
        ("osint_resolver_reference_list_ambiguous_total", ambiguous),
        (
            "osint_resolver_reference_list_stale_skipped_total",
            stale_skipped,
        ),
        ("osint_resolver_reference_list_truncated_total", truncated),
        (
            "osint_resolver_reference_list_skipped_type_total",
            skipped_type,
        ),
        (
            "osint_resolver_reference_list_skipped_merged_total",
            skipped_merged,
        ),
        // 不為 0 代表名單 key 與 Entity 名稱的兩套正規化在某些名稱上分岔了。
        (
            "osint_resolver_reference_list_guard_rejected_total",
            guard_rejected,
        ),
        // 這兩個是成本：每次 resolve 多打了幾次 canonical／名單查詢。
        (
            "osint_resolver_reference_list_name_lookups_total",
            name_lookups,
        ),
        (
            "osint_resolver_reference_list_list_lookups_total",
            list_lookups,
        ),
    ]
}

/// 名單方法的全部指標名稱（11 個計數＋[`METRIC_REFERENCE_LIST_ERRORS`]）。
#[must_use]
pub fn reference_list_metric_names() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = stat_counters(&ReferenceListStats::default())
        .iter()
        .map(|(name, _)| *name)
        .collect();
    names.push(METRIC_REFERENCE_LIST_ERRORS);
    names
}

/// 把全部名稱登錄成 0，讓「沒跑過」與「跑過但 0 筆」在 `/metrics` 上分得開。
pub(crate) fn register_metrics(metrics: &MetricsRegistry) {
    for name in reference_list_metric_names() {
        metrics.inc(name, 0);
    }
}

/// 把一次 `check_reference_list` 的計數加到指標上。
pub(crate) fn record_stats(metrics: &MetricsRegistry, stats: &ReferenceListStats) {
    for (name, n) in stat_counters(stats) {
        if n > 0 {
            metrics.inc(name, n);
        }
    }
}

/// 注入 [`crate::ResolverService`] 的名單 store 與已檢查過的設定。
#[derive(Clone)]
pub struct ReferenceListWiring {
    pub store: SharedReferenceListStore,
    pub config: ReferenceListConfig,
}

impl fmt::Debug for ReferenceListWiring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReferenceListWiring")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// `[resolver.reference_list]` 的原始值。resolver 不依賴 `core-config`，組裝端把設定段的欄位
/// 抄進來，再交給 [`assemble_reference_list_config`]。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferenceListSettings {
    pub enabled: bool,
    /// `EntityType` 的 snake_case 名稱，尚未解析。
    pub entity_types: Vec<String>,
    pub max_keys_per_entity: usize,
    pub max_entries_per_key: u32,
    pub max_entries_total: usize,
    pub max_name_lookups: usize,
    pub max_candidates: usize,
}

/// 檢查 `[resolver.reference_list]` 並轉成 [`ReferenceListConfig`]。**不會失敗**：
///
/// * `entity_types` 含不認識的型別 → `error!`，回傳的設定 `enabled = false`（強制停用）。
///   選「停用」而不是「略過那一個」：打錯字的型別會永遠不查名單而且沒有任何訊息；
///   也不讓服務啟動失敗——名單只是輔助證據，不該拖垮 resolve 的其他方法。
/// * `enabled = true` 但 `entity_types` 是空的 → `warn!`（等同永遠不查），仍回 `enabled = true`。
/// * 最後一律用 `info!` 記下這個方法是開還是關，讓「沒產生候選」和「被關掉」分得開。
#[must_use]
pub fn assemble_reference_list_config(
    settings: &ReferenceListSettings,
    component: &str,
) -> ReferenceListConfig {
    let (entity_types, types_ok) = match parse_reference_list_entity_types(&settings.entity_types) {
        Ok(types) => (types, true),
        Err(err) => {
            error!(
                component,
                error = %err,
                "[resolver.reference_list] entity_types 設定有誤。已強制停用 reference_list 方法，\
                 其他 resolution method 不受影響；請修正設定後重啟"
            );
            (Vec::new(), false)
        }
    };
    let enabled = settings.enabled && types_ok;
    if enabled && entity_types.is_empty() {
        warn!(
            component,
            "[resolver.reference_list] entity_types 是空清單：reference_list 方法永遠不會查名單"
        );
    }
    let config = ReferenceListConfig {
        enabled,
        entity_types,
        max_keys_per_entity: settings.max_keys_per_entity,
        max_entries_per_key: settings.max_entries_per_key,
        max_entries_total: settings.max_entries_total,
        max_name_lookups: settings.max_name_lookups,
        max_candidates: settings.max_candidates,
    };
    if config.enabled {
        info!(
            component,
            entity_types = ?config.entity_types,
            max_keys_per_entity = config.max_keys_per_entity,
            max_entries_per_key = config.max_entries_per_key,
            max_entries_total = config.max_entries_total,
            max_name_lookups = config.max_name_lookups,
            max_candidates = config.max_candidates,
            "resolver 的 reference_list 方法：啟用"
        );
    } else {
        info!(
            component,
            configured_enabled = settings.enabled,
            "resolver 的 reference_list 方法：停用（不會查名單、不會產生 reference_list 候選）"
        );
    }
    config
}

/// 這份名單的 active 版本是不是用**目前**的 key 規則算的。
///
/// 沒有 active 版本時回 `false`：這個值回答的是「這份名單現在能不能拿來配對」，
/// 沒有 active 版本就是不能。要分辨「過時」與「沒有 active」看 `active_version` 是不是 `null`。
#[must_use]
pub fn reference_list_key_normalizer_current(info: &ReferenceListInfo) -> bool {
    info.active_version
        .as_ref()
        .is_some_and(|v| v.key_normalizer == KEY_NORMALIZER_VERSION)
}

/// active 版本存在、但 `key_normalizer` 不是目前版本的名單。
#[must_use]
pub fn stale_reference_lists(infos: &[ReferenceListInfo]) -> Vec<&ReferenceListInfo> {
    infos
        .iter()
        .filter(|info| {
            info.active_version.is_some() && !reference_list_key_normalizer_current(info)
        })
        .collect()
}

/// 啟動時檢查一次：active 版本的 `key_normalizer` 過時就記 `warn!`。
///
/// 查詢時只看得到「命中了」的過時列（計 `stale_skipped`）；「該中卻沒中」是靜默的，
/// 所以啟動時要整份看一次。查詢失敗只記 `warn!`、**不擋啟動**。
///
/// 回傳過時的名單數；查詢失敗回 `None`。
pub async fn warn_stale_reference_lists<L>(lists: &L, component: &str) -> Option<usize>
where
    L: ReferenceListStore + ?Sized,
{
    let infos = match lists.list_reference_lists().await {
        Ok(infos) => infos,
        Err(err) => {
            warn!(
                component,
                error = %err,
                "啟動時讀不到參考名單清單，無法檢查 key_normalizer 是否過時（不影響啟動）"
            );
            return None;
        }
    };
    let stale = stale_reference_lists(&infos);
    for info in &stale {
        warn!(
            component,
            list = %info.list.name,
            version = info.active_version.as_ref().map(|v| v.version.as_str()),
            key_normalizer = info.active_version.as_ref().map(|v| v.key_normalizer.as_str()),
            current = KEY_NORMALIZER_VERSION,
            "參考名單 active 版本的 key_normalizer 過時：這份名單不會產生 reference_list 候選，\
             直到它的 key 用目前規則重算"
        );
    }
    info!(
        component,
        lists = infos.len(),
        stale = stale.len(),
        "參考名單 key_normalizer 檢查完成"
    );
    Some(stale.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    use chrono::{TimeZone, Utc};
    use core_model::EntityType;
    use storage_core::{ReferenceList, ReferenceListVersion};
    use uuid::Uuid;

    fn settings(enabled: bool, types: &[&str]) -> ReferenceListSettings {
        ReferenceListSettings {
            enabled,
            entity_types: types.iter().map(ToString::to_string).collect(),
            max_keys_per_entity: 3,
            max_entries_per_key: 4,
            max_entries_total: 5,
            max_name_lookups: 6,
            max_candidates: 7,
        }
    }

    // 計畫 §8 案例 13。
    #[test]
    fn unknown_entity_type_force_disables_the_method() {
        let cfg = assemble_reference_list_config(
            &settings(true, &["organization", "spaceship", "ThreatActor"]),
            "test",
        );
        assert!(!cfg.enabled, "不認識的型別必須強制停用");
        assert!(cfg.entity_types.is_empty(), "不可只留下認得的那幾個");
    }

    #[test]
    fn valid_settings_are_copied_and_parsed() {
        let cfg = assemble_reference_list_config(
            &settings(true, &["organization", "threat_actor", "organization"]),
            "test",
        );
        assert_eq!(
            cfg,
            ReferenceListConfig {
                enabled: true,
                entity_types: vec![EntityType::Organization, EntityType::ThreatActor],
                max_keys_per_entity: 3,
                max_entries_per_key: 4,
                max_entries_total: 5,
                max_name_lookups: 6,
                max_candidates: 7,
            }
        );
    }

    #[test]
    fn disabled_stays_disabled_and_empty_types_stay_enabled() {
        assert!(!assemble_reference_list_config(&settings(false, &["person"]), "test").enabled);
        // 關著的時候型別打錯也還是關著（不會因為別的原因變成開）。
        assert!(!assemble_reference_list_config(&settings(false, &["nope"]), "test").enabled);
        let empty = assemble_reference_list_config(&settings(true, &[]), "test");
        assert!(empty.enabled);
        assert!(empty.entity_types.is_empty());
    }

    #[test]
    fn metric_names_are_valid_unique_and_cover_every_stat() {
        let names = reference_list_metric_names();
        assert_eq!(names.len(), 12);
        let mut sorted = names.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), names.len(), "名稱不可重複：{names:?}");
        for required in [
            "runs",
            "entry_hits",
            "candidates",
            "ambiguous",
            "stale_skipped",
            "truncated",
            "errors",
            "skipped_type",
        ] {
            let name = format!("osint_resolver_reference_list_{required}_total");
            assert!(names.contains(&name.as_str()), "缺 {name}");
        }
        // 名稱不合法會被 registry 靜默丟掉；登錄後每個都要真的出現在輸出裡。
        let metrics = MetricsRegistry::new();
        register_metrics(&metrics);
        let text = metrics.render_prometheus();
        for name in names {
            assert!(text.contains(&format!("{name} 0\n")), "{name} 沒有登錄成 0");
        }
    }

    fn info(name: &str, key_normalizer: Option<&str>) -> ReferenceListInfo {
        let list_id = Uuid::now_v7();
        let at = Utc.with_ymd_and_hms(2026, 12, 9, 8, 0, 0).unwrap();
        ReferenceListInfo {
            list: ReferenceList {
                id: list_id,
                name: name.into(),
                source_url: "https://example.invalid/list".into(),
                license: "test".into(),
                attribution: "test".into(),
                created_at: at,
                updated_at: at,
            },
            active_version: key_normalizer.map(|k| ReferenceListVersion {
                id: Uuid::now_v7(),
                list_id,
                version: "1".into(),
                fetched_at: at,
                source_sha256: "a".repeat(64),
                key_normalizer: k.into(),
                entry_count: 1,
                alias_count: 1,
                aliases_truncated: 0,
                active: true,
                imported_at: at,
                imported_by: "unit-test".into(),
            }),
            version_count: u64::from(key_normalizer.is_some()),
        }
    }

    #[test]
    fn key_normalizer_current_and_stale_listing() {
        let current = info("current", Some(KEY_NORMALIZER_VERSION));
        let stale = info("stale", Some("name-lexicon-key/0"));
        let inactive = info("inactive", None);
        assert!(reference_list_key_normalizer_current(&current));
        assert!(!reference_list_key_normalizer_current(&stale));
        assert!(
            !reference_list_key_normalizer_current(&inactive),
            "沒有 active 版本：不能拿來配對"
        );
        let infos = [current, stale, inactive];
        let names: Vec<&str> = stale_reference_lists(&infos)
            .iter()
            .map(|i| i.list.name.as_str())
            .collect();
        assert_eq!(names, ["stale"], "沒有 active 版本的不算過時");
    }

    // ---- 啟動路徑（第 2 步只編譯過、沒有任何測試執行到的部分）----

    use storage_core::mock::MockReferenceListStore;
    use storage_core::{ReferenceAliasInput, ReferenceEntryInput, ReferenceListMeta};
    use tracing::Level;

    use crate::test_support::{FailingLists, LogCapture};

    /// 查詢失敗：回 `None`、只記一筆 warn、不 panic 也不回錯（呼叫端因此不會擋啟動）。
    #[tokio::test]
    async fn warn_stale_query_failure_returns_none_and_only_warns() {
        let (capture, _guard) = LogCapture::install();
        let got = warn_stale_reference_lists(&FailingLists, "unit").await;
        assert_eq!(got, None);
        let logs = capture.logs();
        assert_eq!(
            capture.count(Level::WARN, "啟動時讀不到參考名單清單"),
            1,
            "{logs:?}"
        );
        assert_eq!(
            capture.count(Level::WARN, "測試注入：名單 store 不可用"),
            1,
            "warn 要帶原始錯誤：{logs:?}"
        );
        assert!(
            logs.iter().all(|l| l.level != Level::ERROR),
            "查詢失敗不是 error：{logs:?}"
        );
        assert_eq!(
            capture.count(Level::INFO, "key_normalizer 檢查完成"),
            0,
            "沒查到就不該說檢查完成：{logs:?}"
        );
    }

    /// 查得到而且沒有過時的名單：回 `Some(0)`、沒有 warn、有一筆「檢查完成」。
    /// 也經 `&dyn`（生產端傳的是 `&*Arc<dyn ReferenceListStore>`）。
    #[tokio::test]
    async fn warn_stale_with_current_list_reports_zero_without_warning() {
        let lists = MockReferenceListStore::new();
        lists
            .import_version(
                &ReferenceListMeta {
                    name: "tw-gov-agencies".into(),
                    source_url: "https://example.invalid/list".into(),
                    license: "test".into(),
                    attribution: "test".into(),
                },
                &storage_core::ReferenceVersionMeta {
                    version: "1".into(),
                    fetched_at: Utc.with_ymd_and_hms(2026, 12, 9, 8, 0, 0).unwrap(),
                    source_sha256: "b".repeat(64),
                    imported_by: "unit-test".into(),
                },
                &[ReferenceEntryInput {
                    external_id: "A01".into(),
                    entity_type: EntityType::Organization,
                    canonical_name: "數位發展部".into(),
                    aliases: vec![ReferenceAliasInput::new("數位發展部", None)],
                }],
            )
            .await
            .expect("匯入");
        let shared: SharedReferenceListStore = Arc::new(lists);

        let (capture, _guard) = LogCapture::install();
        assert_eq!(warn_stale_reference_lists(&*shared, "unit").await, Some(0));
        let logs = capture.logs();
        assert!(logs.iter().all(|l| l.level != Level::WARN), "{logs:?}");
        assert_eq!(
            capture.count(Level::INFO, "key_normalizer 檢查完成"),
            1,
            "{logs:?}"
        );
    }

    /// `assemble_reference_list_config` 的 log：開／關各記一筆 info；型別打錯記 error 並改記「停用」；
    /// 空清單記 warn。這些是「沒產生候選」與「被關掉」在 log 上分得開的依據。
    #[test]
    fn assemble_logs_enabled_disabled_and_misconfiguration() {
        let run = |s: &ReferenceListSettings| {
            let (capture, guard) = LogCapture::install();
            let cfg = assemble_reference_list_config(s, "unit");
            drop(guard);
            (cfg, capture)
        };

        let (cfg, logs) = run(&settings(true, &["threat_actor"]));
        assert!(cfg.enabled);
        assert_eq!(logs.count(Level::INFO, "reference_list 方法：啟用"), 1);
        assert_eq!(logs.count(Level::INFO, "reference_list 方法：停用"), 0);
        assert_eq!(
            logs.logs().len(),
            1,
            "啟用且設定正確只記一筆：{:?}",
            logs.logs()
        );

        let (cfg, logs) = run(&settings(false, &["threat_actor"]));
        assert!(!cfg.enabled);
        assert_eq!(logs.count(Level::INFO, "reference_list 方法：停用"), 1);
        assert_eq!(logs.count(Level::INFO, "configured_enabled=false"), 1);
        assert_eq!(logs.logs().len(), 1, "{:?}", logs.logs());

        let (cfg, logs) = run(&settings(true, &["spaceship"]));
        assert!(!cfg.enabled);
        assert_eq!(
            logs.count(Level::ERROR, "已強制停用 reference_list 方法"),
            1
        );
        assert_eq!(
            logs.count(Level::ERROR, "spaceship"),
            1,
            "{:?}",
            logs.logs()
        );
        // 設定寫的是開、實際是關：停用那筆 info 要看得出來。
        assert_eq!(logs.count(Level::INFO, "configured_enabled=true"), 1);
        assert_eq!(logs.count(Level::INFO, "reference_list 方法：啟用"), 0);

        let (cfg, logs) = run(&settings(true, &[]));
        assert!(cfg.enabled);
        assert_eq!(logs.count(Level::WARN, "entity_types 是空清單"), 1);
        assert_eq!(logs.count(Level::INFO, "reference_list 方法：啟用"), 1);
    }
}
