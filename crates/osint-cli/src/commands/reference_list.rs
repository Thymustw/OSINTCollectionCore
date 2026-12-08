//! `osint-cli reference-list ...`（ADR-018 M-b）。
//!
//! **這是 osint-cli 唯一會寫入的子命令，而且它不直連資料庫**：在本機解析原始檔、算原始檔 sha256、
//! 組 JSON 呼叫 core-api 的 admin endpoint——RBAC（admin）與稽核都在 API 那一側（owner 裁決 Q2 (a)）。
//! 其他子命令仍是「直連 DB 的唯讀查詢」，兩條路徑的信任模型不同，所以這個子命令另外需要
//! `--api-url` 與 `OSINT_API_TOKEN`。
//!
//! token 只從環境變數讀，不收命令列參數：命令列參數會留在 shell history 與 `ps` 輸出裡。

use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::cli::{ReferenceFormat, ReferenceListAction};
use crate::context::Context;
use crate::error::CliError;
use crate::output::{Format, print_json, print_table};
use crate::reference_parse::{
    Parsed, parse_attack_stix, parse_custom_csv, parse_tw_gov_csv, parse_wikidata_json,
};

/// API token 的環境變數名稱。
pub const TOKEN_ENV: &str = "OSINT_API_TOKEN";
/// 原始檔大小上限。超過的檔案在本機就擋下，不讀進記憶體。
/// ATT&CK enterprise bundle 約 55 MB（eval/build_merge_pairs_round2.py 的記錄）。
const MAX_SOURCE_BYTES: u64 = 512 * 1024 * 1024;

fn invalid(message: impl Into<String>) -> CliError {
    CliError::InvalidArgument {
        message: message.into(),
    }
}

fn token() -> Result<String, CliError> {
    std::env::var(TOKEN_ENV)
        .ok()
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            invalid(format!(
                "缺環境變數 `{TOKEN_ENV}`。名單匯入需要 **admin** 角色的 API token：\
                 請 admin 用 `POST /api/v1/tokens` 簽一把 role=admin 的 token，再 `export {TOKEN_ENV}=...`"
            ))
        })
}

fn client() -> Result<reqwest::Client, CliError> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(300))
        // 不跟隨 redirect：token 會被帶到 redirect 目的地。
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|err| CliError::Api {
            message: format!("建立 HTTP client 失敗：{err}"),
        })
}

fn base_url(ctx: &Context, override_url: Option<&str>) -> String {
    let raw = override_url.map_or_else(|| format!("http://{}", ctx.cfg.http.bind), str::to_string);
    raw.trim_end_matches('/').to_string()
}

async fn call(
    request: reqwest::RequestBuilder,
    what: &str,
) -> Result<(reqwest::StatusCode, Value), CliError> {
    let response = request.send().await.map_err(|err| CliError::Api {
        message: format!(
            "{what}：連不上 core-api（{err}）。請確認 osint-api 在跑，或用 --api-url 指定位址"
        ),
    })?;
    let status = response.status();
    let text = response.text().await.unwrap_or_default();
    let body: Value = serde_json::from_str(&text).unwrap_or(Value::String(text));
    if status.is_success() {
        return Ok((status, body));
    }
    let detail = body
        .get("message")
        .and_then(Value::as_str)
        .map_or_else(|| body.to_string(), str::to_string);
    Err(CliError::Api {
        message: format!(
            "{what} 失敗：HTTP {status}：{detail}{}",
            if status == reqwest::StatusCode::FORBIDDEN {
                "\n下一步：名單匯入／切換需要 admin 角色的 token"
            } else {
                ""
            }
        ),
    })
}

/// 解析原始檔。`entity_type` 只給 wikidata-json 用。
pub fn parse(format: ReferenceFormat, bytes: &[u8], entity_type: &str) -> Result<Parsed, String> {
    match format {
        ReferenceFormat::AttackStix => parse_attack_stix(bytes),
        ReferenceFormat::TwGovCsv => parse_tw_gov_csv(bytes),
        ReferenceFormat::WikidataJson => parse_wikidata_json(bytes, entity_type),
        ReferenceFormat::CustomCsv => parse_custom_csv(bytes),
    }
}

/// 組 API body。純函式，給單元測試驗。
#[allow(clippy::too_many_arguments)]
pub fn build_body(
    parsed: &Parsed,
    source_url: &str,
    license: &str,
    attribution: &str,
    version: &str,
    fetched_at: DateTime<Utc>,
    source_sha256: &str,
) -> Value {
    json!({
        "source_url": source_url,
        "license": license,
        "attribution": attribution,
        "version": version,
        "fetched_at": fetched_at,
        "source_sha256": source_sha256,
        "entries": parsed.entries,
    })
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn read_source(path: &Path) -> Result<Vec<u8>, CliError> {
    let meta = std::fs::metadata(path)
        .map_err(|err| invalid(format!("讀不到 `{}`：{err}", path.display())))?;
    if meta.len() > MAX_SOURCE_BYTES {
        return Err(invalid(format!(
            "`{}` 有 {} bytes，超過 {MAX_SOURCE_BYTES} 上限",
            path.display(),
            meta.len()
        )));
    }
    std::fs::read(path).map_err(|err| invalid(format!("讀不到 `{}`：{err}", path.display())))
}

pub async fn run(ctx: &Context, action: ReferenceListAction) -> Result<(), CliError> {
    match action {
        ReferenceListAction::Import(args) => {
            let bytes = read_source(&args.file)?;
            let sha = sha256_hex(&bytes);
            let parsed = parse(args.format, &bytes, &args.entity_type)
                .map_err(|err| invalid(format!("解析 `{}` 失敗：{err}", args.file.display())))?;
            if parsed.entries.is_empty() {
                return Err(invalid(format!(
                    "`{}` 解析出 0 筆。請確認 --format 與檔案相符（略過：{:?}）",
                    args.file.display(),
                    parsed.skipped
                )));
            }
            let version = args
                .version
                .clone()
                .or_else(|| parsed.detected_version.clone())
                .ok_or_else(|| {
                    invalid(
                        "這個檔案沒有自帶版本號，請用 --version 指定（例如匯入日期 2026-12-08）",
                    )
                })?;
            let fetched_at = match &args.fetched_at {
                Some(raw) => DateTime::parse_from_rfc3339(raw)
                    .map(|d| d.with_timezone(&Utc))
                    .map_err(|err| invalid(format!("--fetched-at 不是 RFC3339：{err}")))?,
                None => std::fs::metadata(&args.file)
                    .and_then(|m| m.modified())
                    .map(DateTime::<Utc>::from)
                    .unwrap_or_else(|_| Utc::now()),
            };
            let attribution = match (&args.attribution, &args.attribution_file) {
                (Some(text), None) => text.clone(),
                (None, Some(path)) => std::fs::read_to_string(path).map_err(|err| {
                    invalid(format!(
                        "讀不到 --attribution-file `{}`：{err}",
                        path.display()
                    ))
                })?,
                _ => {
                    return Err(invalid(
                        "--attribution 與 --attribution-file 恰好給一個（顯名／版權聲明全文，見 docs/legal/THIRD_PARTY_DATA.md）",
                    ));
                }
            };
            let body = build_body(
                &parsed,
                &args.source_url,
                &args.license,
                attribution.trim(),
                &version,
                fetched_at,
                &sha,
            );
            eprintln!(
                "解析 `{}`：{} 筆、原始檔 sha256 {sha}、版本 {version}；略過 {:?}",
                args.file.display(),
                parsed.entries.len(),
                parsed.skipped
            );
            if args.dry_run {
                return print_json(&body);
            }
            let url = format!(
                "{}/api/v1/admin/reference-lists/{}/versions",
                base_url(ctx, args.api_url.as_deref()),
                args.list
            );
            let (_, report) = call(
                client()?.post(url).bearer_auth(token()?).json(&body),
                "匯入名單",
            )
            .await?;
            print_report(ctx, &report)
        }
        ReferenceListAction::Activate {
            list,
            version,
            api_url,
        } => {
            let url = format!(
                "{}/api/v1/admin/reference-lists/{list}/activate",
                base_url(ctx, api_url.as_deref())
            );
            let (_, report) = call(
                client()?
                    .post(url)
                    .bearer_auth(token()?)
                    .json(&json!({ "version": version })),
                "切換名單版本",
            )
            .await?;
            print_json(&report)
        }
        ReferenceListAction::List { api_url } => {
            let url = format!(
                "{}/api/v1/reference-lists",
                base_url(ctx, api_url.as_deref())
            );
            let (_, body) = call(client()?.get(url).bearer_auth(token()?), "列出名單").await?;
            if ctx.format == Format::Json {
                return print_json(&body);
            }
            let rows = body
                .get("lists")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(|info| {
                    let v = &info["active_version"];
                    vec![
                        info["list"]["name"].as_str().unwrap_or("").to_string(),
                        v["version"].as_str().unwrap_or("（無 active）").to_string(),
                        v["entry_count"].to_string(),
                        v["alias_count"].to_string(),
                        info["version_count"].to_string(),
                        info["list"]["license"].as_str().unwrap_or("").to_string(),
                    ]
                })
                .collect();
            print_table(
                &[
                    "名單",
                    "active 版本",
                    "entries",
                    "aliases",
                    "版本數",
                    "授權",
                ],
                rows,
                "：還沒有匯入任何名單。見 docs/user/reference-lists.md",
            );
            Ok(())
        }
    }
}

fn print_report(ctx: &Context, report: &Value) -> Result<(), CliError> {
    if ctx.format == Format::Json {
        return print_json(report);
    }
    println!(
        "結果：{}　名單 {} 版本 {}（active={}）",
        report["outcome"].as_str().unwrap_or("?"),
        report["list_name"].as_str().unwrap_or("?"),
        report["version"].as_str().unwrap_or("?"),
        report["active"]
    );
    println!(
        "entries {}、aliases {}、截斷 {}、合併 {}、空 key 丟棄 {}；被換下的舊版本：{}",
        report["entry_count"],
        report["alias_count"],
        report["aliases_truncated"],
        report["aliases_merged"],
        report["aliases_dropped_empty"],
        report["previous_active_version"]
            .as_str()
            .unwrap_or("（無）")
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_has_no_normalized_key_and_carries_sha() {
        let parsed = parse(
            ReferenceFormat::CustomCsv,
            "external_id,entity_type,canonical_name,alias,lang\nx,organization,外交部,MOFA,en\n"
                .as_bytes(),
            "organization",
        )
        .unwrap();
        let sha = sha256_hex(b"raw file");
        let body = build_body(&parsed, "u", "l", "a", "v1", Utc::now(), &sha);
        assert_eq!(body["source_sha256"], sha);
        assert_eq!(sha.len(), 64);
        let text = body.to_string();
        assert!(!text.contains("normalized_key"), "key 由伺服器算：{text}");
        assert_eq!(body["entries"][0]["aliases"][1]["alias"], "MOFA");
        assert!(
            body["entries"][0]["aliases"][0].get("lang").is_none(),
            "lang 為 None 時不送欄位"
        );
    }
}
