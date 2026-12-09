//! 外部參考名單 API（ADR-018 M-b；owner 裁決 Q2 (a)：Admin endpoint＋CLI 薄包裝）。
//!
//! | 方法 | 路徑 | 權限 | 稽核 |
//! |---|---|---|---|
//! | POST | `/api/v1/admin/reference-lists/{name}/versions` | admin | `reference_list.import`（成功、Unchanged、失敗都寫） |
//! | POST | `/api/v1/admin/reference-lists/{name}/activate` | admin | `reference_list.activate` |
//! | GET | `/api/v1/reference-lists` | viewer 以上 | — |
//!
//! # 匯入 body 的信任邊界
//!
//! body 是 `osint-cli reference-list import` 在本機解析原始檔後組成的 JSON。伺服器端：
//! - **重算 `normalized_key`**：body 裡沒有 key 欄位（`deny_unknown_fields`，送了就 400），
//!   key 只能經 `storage_core::ReferenceAliasInput::new` 算；
//! - 驗 `source_sha256` 格式（64 字元小寫 hex）——伺服器拿不到原始檔，**無法**驗證它真的是原始檔的雜湊，
//!   只記錄（稽核與版本表）供追溯；
//! - 驗 entry 數上限、body 大小上限（`[reference_lists].max_import_bytes`）、`external_id` 不重複、entity_type 合法。
//!
//! 名單只產生 Pending 候選、預設不參與自動核准（ADR-018 M-a `eligible_methods`）。投毒的最壞後果見
//! `docs/security/SECURITY_THREAT_MODEL.md`「名單投毒／竄改」。

use std::collections::HashSet;

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use core_model::EntityType;
use core_security::{Permission, Principal};
use serde::{Deserialize, Serialize};
use serde_json::json;
use storage_core::{
    ActivateReport, ImportOutcome, ImportReport, REFERENCE_ENTRIES_PER_IMPORT_MAX,
    ReferenceAliasInput, ReferenceEntryInput, ReferenceListInfo, ReferenceListMeta,
    ReferenceVersionMeta, is_valid_reference_list_name, is_valid_sha256_hex,
};

use crate::error::ApiError;
use crate::extractors::ClientIp;
use crate::resources::{AuditEvent, audit, rejected_metadata};
use crate::state::{AppState, SharedReferenceLists};

pub const AUDIT_REFERENCE_LIST_IMPORT: &str = "reference_list.import";
pub const AUDIT_REFERENCE_LIST_ACTIVATE: &str = "reference_list.activate";

/// `POST /admin/reference-lists/{name}/versions` 的 body。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportVersionBody {
    pub source_url: String,
    pub license: String,
    pub attribution: String,
    pub version: String,
    pub fetched_at: DateTime<Utc>,
    /// 原始檔（下載下來的那個檔，不是這份 JSON）的 sha256，64 字元小寫 hex。
    pub source_sha256: String,
    pub entries: Vec<ImportEntryBody>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportEntryBody {
    pub external_id: String,
    /// `core_model::EntityType` 的 snake_case（`threat_actor`、`organization`…）。
    pub entity_type: String,
    pub canonical_name: String,
    pub aliases: Vec<ImportAliasBody>,
}

/// 刻意**沒有** `normalized_key`：送了會因 `deny_unknown_fields` 回 400（不信任客戶端的 key）。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImportAliasBody {
    pub alias: String,
    #[serde(default)]
    pub lang: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivateBody {
    pub version: String,
}

/// `GET /reference-lists` 的回應。
#[derive(Debug, Serialize)]
pub struct ReferenceListsResponse {
    pub lists: Vec<ReferenceListBody>,
}

/// 一份名單。[`ReferenceListInfo`] 的欄位攤平在同一層（`list`／`active_version`／`version_count`，
/// 與 ADR-018 M-b 的形狀相同），另加 `key_normalizer_current`（M-c 新增，只增不改）。
#[derive(Debug, Serialize)]
pub struct ReferenceListBody {
    #[serde(flatten)]
    pub info: ReferenceListInfo,
    /// active 版本的 key 是不是用**目前**的規則（`name_lexicon::KEY_NORMALIZER_VERSION`）算的。
    ///
    /// `false` = 這份名單現在**不會**產生 `reference_list` 候選：規則過時（命中會被丟掉、
    /// 該中的也可能中不到），或根本沒有 active 版本（此時 `active_version` 是 `null`）。
    pub key_normalizer_current: bool,
}

impl From<ReferenceListInfo> for ReferenceListBody {
    fn from(info: ReferenceListInfo) -> Self {
        let key_normalizer_current = resolver::reference_list_key_normalizer_current(&info);
        Self {
            info,
            key_normalizer_current,
        }
    }
}

fn reference_lists(state: &AppState) -> Result<&SharedReferenceLists, ApiError> {
    state.reference_lists.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "參考名單未接上 canonical store。請設定 DATABASE_URL 並重啟 osint-api",
        )
    })
}

fn check_name(name: &str) -> Result<(), ApiError> {
    if is_valid_reference_list_name(name) {
        Ok(())
    } else {
        Err(ApiError::bad_request(format!(
            "名單名稱 `{name}` 不合法：只能用小寫英數字與連字號、首字不可是連字號、最多 64 字元\
             （例如 mitre-attack-enterprise、tw-gov-agencies）"
        )))
    }
}

/// body → storage 輸入。純函式，給單元測試直接驗。
pub(crate) fn parse_import_body(
    name: &str,
    body: &[u8],
    max_bytes: u64,
    imported_by: &str,
) -> Result<
    (
        ReferenceListMeta,
        ReferenceVersionMeta,
        Vec<ReferenceEntryInput>,
    ),
    ApiError,
> {
    check_name(name)?;
    let limit = usize::try_from(max_bytes).unwrap_or(usize::MAX);
    if body.len() > limit {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            format!(
                "名單匯入 body 超過 {limit} bytes 上限。請拆成多份名單，\
                 或請管理者調高 config [reference_lists].max_import_bytes"
            ),
        ));
    }
    if body.is_empty() {
        return Err(ApiError::bad_request(
            "請求 body 是空的。請用 `osint-cli reference-list import` 產生匯入 JSON",
        ));
    }
    let parsed: ImportVersionBody = serde_json::from_slice(body).map_err(|err| {
        ApiError::bad_request(format!(
            "不是合法的名單匯入 JSON：{err}。必要欄位：source_url、license、attribution、version、\
             fetched_at、source_sha256、entries[{{external_id, entity_type, canonical_name, aliases[{{alias, lang}}]}}]；\
             不接受 normalized_key（伺服器端計算）"
        ))
    })?;
    if !is_valid_sha256_hex(&parsed.source_sha256) {
        return Err(ApiError::unprocessable(
            "source_sha256 必須是 64 字元小寫 hex（原始檔的 sha256）",
        ));
    }
    if parsed.entries.len() > REFERENCE_ENTRIES_PER_IMPORT_MAX {
        return Err(ApiError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload_too_large",
            format!(
                "entries 有 {} 筆，超過單次匯入上限 {REFERENCE_ENTRIES_PER_IMPORT_MAX}。請拆成多份名單",
                parsed.entries.len()
            ),
        ));
    }
    let mut seen = HashSet::with_capacity(parsed.entries.len());
    let mut entries = Vec::with_capacity(parsed.entries.len());
    for e in parsed.entries {
        let external_id = e.external_id.trim().to_string();
        if !seen.insert(external_id.clone()) {
            return Err(ApiError::unprocessable(format!(
                "external_id `{external_id}` 在同一次匯入裡重複。同一個對象請合併成一筆（別名放進 aliases）"
            )));
        }
        let entity_type: EntityType =
            serde_json::from_value(json!(e.entity_type.trim())).map_err(|_| {
                ApiError::unprocessable(format!(
                    "external_id `{external_id}` 的 entity_type `{}` 不認得。請用 snake_case，\
                     例如 threat_actor、organization、person",
                    e.entity_type
                ))
            })?;
        entries.push(ReferenceEntryInput {
            external_id,
            entity_type,
            canonical_name: e.canonical_name.trim().to_string(),
            aliases: e
                .aliases
                .iter()
                .map(|a| ReferenceAliasInput::new(&a.alias, a.lang.as_deref()))
                .collect(),
        });
    }
    Ok((
        ReferenceListMeta {
            name: name.to_string(),
            source_url: parsed.source_url,
            license: parsed.license,
            attribution: parsed.attribution,
        },
        ReferenceVersionMeta {
            version: parsed.version.trim().to_string(),
            fetched_at: parsed.fetched_at,
            source_sha256: parsed.source_sha256,
            imported_by: imported_by.to_string(),
        },
        entries,
    ))
}

/// `POST /api/v1/admin/reference-lists/{name}/versions`（admin）。
///
/// 回 201（新版本）或 200（`Unchanged`：同一份原始檔已匯入過）。
pub async fn import_version(
    State(state): State<AppState>,
    principal: Principal,
    ip: ClientIp,
    Path(name): Path<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<ImportReport>), ApiError> {
    principal.role.require(Permission::Admin)?;
    let result = import_inner(&state, &principal, &name, &body).await;
    match &result {
        Ok(report) => {
            state.metrics.inc(metric_name(report.outcome), 1);
            audit(
                &state,
                &principal,
                &ip,
                AuditEvent {
                    action: AUDIT_REFERENCE_LIST_IMPORT,
                    resource_type: "reference_list",
                    resource_id: Some(report.version_id.to_string()),
                    outcome: "success",
                    metadata: json!({
                        "list": report.list_name,
                        "result": report.outcome,
                        "version": report.version,
                        "source_sha256": report.source_sha256,
                        "entry_count": report.entry_count,
                        "alias_count": report.alias_count,
                        "aliases_truncated": report.aliases_truncated,
                        "previous_active_version": report.previous_active_version,
                        "bytes": body.len(),
                    }),
                },
            )
            .await;
        }
        Err(err) => {
            state
                .metrics
                .inc("osint_reference_list_import_failed_total", 1);
            audit(
                &state,
                &principal,
                &ip,
                AuditEvent {
                    action: AUDIT_REFERENCE_LIST_IMPORT,
                    resource_type: "reference_list",
                    resource_id: None,
                    outcome: "rejected",
                    metadata: rejected_metadata(err, json!({ "list": name, "bytes": body.len() })),
                },
            )
            .await;
        }
    }
    result.map(|report| {
        let status = match report.outcome {
            ImportOutcome::Imported => StatusCode::CREATED,
            ImportOutcome::Unchanged => StatusCode::OK,
        };
        (status, Json(report))
    })
}

fn metric_name(outcome: ImportOutcome) -> &'static str {
    match outcome {
        ImportOutcome::Imported => "osint_reference_list_imported_total",
        ImportOutcome::Unchanged => "osint_reference_list_import_unchanged_total",
    }
}

async fn import_inner(
    state: &AppState,
    principal: &Principal,
    name: &str,
    body: &Bytes,
) -> Result<ImportReport, ApiError> {
    let (list, version, entries) = parse_import_body(
        name,
        body,
        state.reference_lists_config.max_import_bytes,
        &principal.subject,
    )?;
    let store = reference_lists(state)?;
    Ok(store.import_version(&list, &version, &entries).await?)
}

/// `POST /api/v1/admin/reference-lists/{name}/activate`（admin）：把指定版本切成 active（回退用）。
pub async fn activate_version(
    State(state): State<AppState>,
    principal: Principal,
    ip: ClientIp,
    Path(name): Path<String>,
    Json(body): Json<ActivateBody>,
) -> Result<Json<ActivateReport>, ApiError> {
    principal.role.require(Permission::Admin)?;
    let result = async {
        check_name(&name)?;
        let store = reference_lists(&state)?;
        Ok::<_, ApiError>(store.activate_version(&name, body.version.trim()).await?)
    }
    .await;
    let (outcome, metadata) = match &result {
        Ok(report) => (
            "success",
            json!({
                "list": name,
                "version": report.activated.version,
                "previous_active_version": report.previous_active_version,
            }),
        ),
        Err(err) => (
            "rejected",
            rejected_metadata(err, json!({ "list": name, "version": body.version })),
        ),
    };
    audit(
        &state,
        &principal,
        &ip,
        AuditEvent {
            action: AUDIT_REFERENCE_LIST_ACTIVATE,
            resource_type: "reference_list",
            resource_id: result.as_ref().ok().map(|r| r.activated.id.to_string()),
            outcome,
            metadata,
        },
    )
    .await;
    result.map(Json)
}

/// `GET /api/v1/reference-lists`（viewer 以上）：名單、active 版本、筆數、授權與顯名全文，
/// 以及 `key_normalizer_current`（這份名單現在能不能拿來配對）。
pub async fn list_reference_lists(
    State(state): State<AppState>,
    principal: Principal,
) -> Result<Json<ReferenceListsResponse>, ApiError> {
    principal.role.require(Permission::Read)?;
    let store = reference_lists(&state)?;
    Ok(Json(ReferenceListsResponse {
        lists: store
            .list_reference_lists()
            .await?
            .into_iter()
            .map(ReferenceListBody::from)
            .collect(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(extra_alias_field: bool) -> Vec<u8> {
        let mut alias = json!({"alias": "國家安全部", "lang": "zh-tw"});
        if extra_alias_field {
            alias["normalized_key"] = json!("attacker-chosen");
        }
        serde_json::to_vec(&json!({
            "source_url": "https://example.invalid",
            "license": "CC0",
            "attribution": "x",
            "version": "2026-12-08",
            "fetched_at": "2026-12-08T00:00:00Z",
            "source_sha256": "a".repeat(64),
            "entries": [{
                "external_id": "Q1",
                "entity_type": "organization",
                "canonical_name": "國家安全部",
                "aliases": [alias]
            }]
        }))
        .unwrap()
    }

    #[test]
    fn server_recomputes_key_and_rejects_client_key() {
        let (_, _, entries) =
            parse_import_body("custom-aliases", &body(false), 1 << 20, "admin").expect("合法");
        assert_eq!(entries[0].aliases[0].normalized_key(), "国家安全部");
        let err = parse_import_body("custom-aliases", &body(true), 1 << 20, "admin").unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(err.message.contains("normalized_key"), "{}", err.message);
    }

    #[test]
    fn rejects_bad_name_size_sha_type_and_duplicates() {
        let ok = body(false);
        assert_eq!(
            parse_import_body("Bad_Name", &ok, 1 << 20, "a")
                .unwrap_err()
                .status,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            parse_import_body("custom-aliases", &ok, 10, "a")
                .unwrap_err()
                .status,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        let mut v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
        v["source_sha256"] = json!("ABC");
        let err =
            parse_import_body("x", &serde_json::to_vec(&v).unwrap(), 1 << 20, "a").unwrap_err();
        assert_eq!(err.status, StatusCode::UNPROCESSABLE_ENTITY);
        let mut v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
        v["entries"][0]["entity_type"] = json!("spaceship");
        let err =
            parse_import_body("x", &serde_json::to_vec(&v).unwrap(), 1 << 20, "a").unwrap_err();
        assert!(err.message.contains("spaceship"));
        let mut v: serde_json::Value = serde_json::from_slice(&ok).unwrap();
        let first = v["entries"][0].clone();
        v["entries"].as_array_mut().unwrap().push(first);
        let err =
            parse_import_body("x", &serde_json::to_vec(&v).unwrap(), 1 << 20, "a").unwrap_err();
        assert!(err.message.contains("Q1"), "{}", err.message);
    }
}
