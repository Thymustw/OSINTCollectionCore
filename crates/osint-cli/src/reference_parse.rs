//! 參考名單原始檔解析（ADR-018 M-b）。純函式：bytes 進、匯入 JSON 的 entries 出，不碰網路與檔案系統。
//!
//! 只解析、不算 `normalized_key`——key 由伺服器端計算（`POST /admin/reference-lists/{name}/versions`
//! 的 body 不接受 key 欄位）。
//!
//! 四種格式：
//!
//! | `--format` | 來源 | external_id | entity_type | aliases |
//! |---|---|---|---|---|
//! | `attack-stix` | MITRE ATT&CK enterprise STIX bundle | `external_references[0].external_id`（G 編號） | `threat_actor` | `name`＋`aliases`（en） |
//! | `tw-gov-csv` | 機關名錄雙語詞彙 CSV（`機關代碼, 機關名稱, 英文名稱, 上層機關`，可有 UTF-8 BOM） | 機關代碼 | `organization` | 中文名（zh-tw）＋英文名（en） |
//! | `wikidata-json` | `wbgetentities` 回應（`{"entities": {...}}`，或多個回應組成的陣列） | Q 號 | `--entity-type`（預設 organization） | labels＋aliases（多語） |
//! | `custom-csv` | 自建別名表 `external_id,entity_type,canonical_name,alias,lang` | 第一欄 | 第二欄 | canonical_name＋每列 alias |

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::Value;

/// 一筆匯入 entry（與 API body 的 `entries[]` 同形）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParsedEntry {
    pub external_id: String,
    pub entity_type: String,
    pub canonical_name: String,
    pub aliases: Vec<ParsedAlias>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ParsedAlias {
    pub alias: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
}

/// 解析結果與「略過了什麼」（不靜默）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Parsed {
    pub entries: Vec<ParsedEntry>,
    /// 檔案自帶的版本（ATT&CK collection 物件的 `x_mitre_version`，若有）。
    pub detected_version: Option<String>,
    /// 略過的紀錄與原因（例：revoked、deprecated、缺 external_id、Wikidata missing）。
    pub skipped: BTreeMap<&'static str, usize>,
}

impl Parsed {
    fn skip(&mut self, reason: &'static str) {
        *self.skipped.entry(reason).or_insert(0) += 1;
    }
}

fn alias(text: &str, lang: Option<&str>) -> Option<ParsedAlias> {
    let text = text.trim();
    (!text.is_empty()).then(|| ParsedAlias {
        alias: text.to_string(),
        lang: lang.map(str::to_string),
    })
}

/// 同一 entry 內原文完全相同的別名只留第一個（正規化後的去重由伺服器做）。
fn dedup(aliases: Vec<ParsedAlias>) -> Vec<ParsedAlias> {
    let mut seen = std::collections::HashSet::new();
    aliases
        .into_iter()
        .filter(|a| seen.insert(a.alias.clone()))
        .collect()
}

/// MITRE ATT&CK enterprise STIX bundle → intrusion-set。
pub fn parse_attack_stix(bytes: &[u8]) -> Result<Parsed, String> {
    let bundle: Value =
        serde_json::from_slice(bytes).map_err(|err| format!("不是合法 JSON：{err}"))?;
    let objects = bundle
        .get("objects")
        .and_then(Value::as_array)
        .ok_or("不是 STIX bundle：缺 `objects` 陣列")?;
    let mut out = Parsed::default();
    for obj in objects {
        let kind = obj.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "x-mitre-collection" {
            // 推測：ATT&CK bundle 的 collection 物件帶 x_mitre_version；沒有就要使用者用 --version 給。
            if let Some(v) = obj.get("x_mitre_version").and_then(Value::as_str) {
                out.detected_version = Some(v.to_string());
            }
            continue;
        }
        if kind != "intrusion-set" {
            continue;
        }
        if obj.get("revoked").and_then(Value::as_bool) == Some(true) {
            out.skip("revoked");
            continue;
        }
        if obj.get("x_mitre_deprecated").and_then(Value::as_bool) == Some(true) {
            out.skip("x_mitre_deprecated");
            continue;
        }
        let Some(external_id) = obj
            .get("external_references")
            .and_then(Value::as_array)
            .and_then(|refs| refs.first())
            .and_then(|r| r.get("external_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            out.skip("缺 external_references[0].external_id");
            continue;
        };
        let Some(name) = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            out.skip("缺 name");
            continue;
        };
        let mut aliases: Vec<ParsedAlias> = alias(name, Some("en")).into_iter().collect();
        if let Some(list) = obj.get("aliases").and_then(Value::as_array) {
            aliases.extend(
                list.iter()
                    .filter_map(Value::as_str)
                    .filter_map(|a| alias(a, Some("en"))),
            );
        }
        out.entries.push(ParsedEntry {
            external_id: external_id.to_string(),
            entity_type: "threat_actor".into(),
            canonical_name: name.to_string(),
            aliases: dedup(aliases),
        });
    }
    Ok(out)
}

fn csv_reader(bytes: &[u8]) -> csv::Reader<&[u8]> {
    // UTF-8 BOM：csv crate 不會自動去掉，留著的話第一欄名稱會是 "\u{feff}機關代碼"、對不到欄位。
    let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(bytes);
    csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .flexible(false)
        .from_reader(bytes)
}

fn column(headers: &csv::StringRecord, name: &str) -> Result<usize, String> {
    headers.iter().position(|h| h == name).ok_or_else(|| {
        format!(
            "CSV 缺欄位 `{name}`。實際欄位：{}",
            headers.iter().collect::<Vec<_>>().join(", ")
        )
    })
}

/// 台灣機關名錄雙語詞彙 CSV。`上層機關` 欄位目前不使用（名單只存名稱與別名）。
pub fn parse_tw_gov_csv(bytes: &[u8]) -> Result<Parsed, String> {
    let mut reader = csv_reader(bytes);
    let headers = reader
        .headers()
        .map_err(|err| format!("讀不到 CSV 標題列：{err}"))?
        .clone();
    let (code, zh, en) = (
        column(&headers, "機關代碼")?,
        column(&headers, "機關名稱")?,
        column(&headers, "英文名稱")?,
    );
    let mut out = Parsed::default();
    for (line, record) in reader.records().enumerate() {
        let record = record.map_err(|err| format!("CSV 第 {} 列：{err}", line + 2))?;
        let id = record.get(code).unwrap_or("").trim();
        let name = record.get(zh).unwrap_or("").trim();
        if id.is_empty() || name.is_empty() {
            out.skip("缺機關代碼或機關名稱");
            continue;
        }
        let aliases = [
            alias(name, Some("zh-tw")),
            alias(record.get(en).unwrap_or(""), Some("en")),
        ]
        .into_iter()
        .flatten()
        .collect();
        out.entries.push(ParsedEntry {
            external_id: id.to_string(),
            entity_type: "organization".into(),
            canonical_name: name.to_string(),
            aliases: dedup(aliases),
        });
    }
    Ok(out)
}

/// `wbgetentities` 回應。canonical_name 取 label 的優先順序：zh-tw → zh-hant → zh → en → 其他第一個。
pub fn parse_wikidata_json(bytes: &[u8], entity_type: &str) -> Result<Parsed, String> {
    let root: Value =
        serde_json::from_slice(bytes).map_err(|err| format!("不是合法 JSON：{err}"))?;
    let responses: Vec<&Value> = match &root {
        Value::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    let mut out = Parsed::default();
    for response in responses {
        let entities = response
            .get("entities")
            .and_then(Value::as_object)
            .ok_or("不是 wbgetentities 回應：缺 `entities` 物件")?;
        for (qid, ent) in entities {
            if ent.get("missing").is_some() {
                out.skip("Wikidata missing");
                continue;
            }
            let labels = ent.get("labels").and_then(Value::as_object);
            let label_of = |lang: &str| {
                labels
                    .and_then(|l| l.get(lang))
                    .and_then(|v| v.get("value"))
                    .and_then(Value::as_str)
            };
            let canonical = ["zh-tw", "zh-hant", "zh", "en"]
                .iter()
                .find_map(|l| label_of(l))
                .or_else(|| {
                    labels
                        .and_then(|l| l.values().next())
                        .and_then(|v| v.get("value"))
                        .and_then(Value::as_str)
                })
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let Some(canonical) = canonical else {
                out.skip("沒有任何 label");
                continue;
            };
            let mut aliases = Vec::new();
            if let Some(labels) = labels {
                for (lang, v) in labels {
                    if let Some(text) = v.get("value").and_then(Value::as_str) {
                        aliases.extend(alias(text, Some(lang)));
                    }
                }
            }
            if let Some(map) = ent.get("aliases").and_then(Value::as_object) {
                for (lang, list) in map {
                    for v in list.as_array().into_iter().flatten() {
                        if let Some(text) = v.get("value").and_then(Value::as_str) {
                            aliases.extend(alias(text, Some(lang)));
                        }
                    }
                }
            }
            out.entries.push(ParsedEntry {
                external_id: qid.clone(),
                entity_type: entity_type.to_string(),
                canonical_name: canonical.to_string(),
                aliases: dedup(aliases),
            });
        }
    }
    Ok(out)
}

/// 自建別名表。同一 external_id 可多列（每列一個別名）；entity_type／canonical_name 在同一 id 內必須一致。
/// canonical_name 自動加入別名（lang 空）。
pub fn parse_custom_csv(bytes: &[u8]) -> Result<Parsed, String> {
    let mut reader = csv_reader(bytes);
    let headers = reader
        .headers()
        .map_err(|err| format!("讀不到 CSV 標題列：{err}"))?
        .clone();
    let (id_col, type_col, name_col, alias_col, lang_col) = (
        column(&headers, "external_id")?,
        column(&headers, "entity_type")?,
        column(&headers, "canonical_name")?,
        column(&headers, "alias")?,
        column(&headers, "lang")?,
    );
    let mut order: Vec<String> = Vec::new();
    let mut by_id: BTreeMap<String, ParsedEntry> = BTreeMap::new();
    let mut out = Parsed::default();
    for (line, record) in reader.records().enumerate() {
        let line = line + 2;
        let record = record.map_err(|err| format!("CSV 第 {line} 列：{err}"))?;
        let get = |i: usize| record.get(i).unwrap_or("").trim();
        let (id, kind, name) = (get(id_col), get(type_col), get(name_col));
        if id.is_empty() || kind.is_empty() || name.is_empty() {
            return Err(format!(
                "CSV 第 {line} 列：external_id、entity_type、canonical_name 都必填"
            ));
        }
        let lang = Some(get(lang_col)).filter(|l| !l.is_empty());
        let entry = by_id.entry(id.to_string()).or_insert_with(|| {
            order.push(id.to_string());
            ParsedEntry {
                external_id: id.to_string(),
                entity_type: kind.to_string(),
                canonical_name: name.to_string(),
                aliases: alias(name, None).into_iter().collect(),
            }
        });
        if entry.entity_type != kind || entry.canonical_name != name {
            return Err(format!(
                "CSV 第 {line} 列：external_id `{id}` 的 entity_type／canonical_name 與前面的列不一致"
            ));
        }
        entry.aliases.extend(alias(get(alias_col), lang));
    }
    for id in order {
        if let Some(mut e) = by_id.remove(&id) {
            e.aliases = dedup(e.aliases);
            out.entries.push(e);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attack_stix_takes_intrusion_sets_and_skips_revoked_deprecated() {
        let bundle = br#"{"type":"bundle","objects":[
          {"type":"x-mitre-collection","x_mitre_version":"20.1"},
          {"type":"intrusion-set","name":"APT28","aliases":["APT28","Fancy Bear","Sofacy"],
           "external_references":[{"source_name":"mitre-attack","external_id":"G0007"}]},
          {"type":"intrusion-set","name":"Old","revoked":true,
           "external_references":[{"external_id":"G0001"}]},
          {"type":"intrusion-set","name":"Dep","x_mitre_deprecated":true,
           "external_references":[{"external_id":"G0002"}]},
          {"type":"intrusion-set","name":"NoRef","external_references":[]},
          {"type":"malware","name":"X-Agent"}
        ]}"#;
        let p = parse_attack_stix(bundle).unwrap();
        assert_eq!(p.detected_version.as_deref(), Some("20.1"));
        assert_eq!(p.entries.len(), 1);
        let e = &p.entries[0];
        assert_eq!(e.external_id, "G0007");
        assert_eq!(e.entity_type, "threat_actor");
        let names: Vec<&str> = e.aliases.iter().map(|a| a.alias.as_str()).collect();
        assert_eq!(
            names,
            ["APT28", "Fancy Bear", "Sofacy"],
            "name 與 aliases 合併去重"
        );
        assert!(e.aliases.iter().all(|a| a.lang.as_deref() == Some("en")));
        assert_eq!(p.skipped["revoked"], 1);
        assert_eq!(p.skipped["x_mitre_deprecated"], 1);
        assert_eq!(p.skipped["缺 external_references[0].external_id"], 1);
        assert!(parse_attack_stix(b"{}").is_err());
    }

    #[test]
    fn tw_gov_csv_with_bom() {
        let csv = "\u{feff}機關代碼, 機關名稱, 英文名稱, 上層機關\n\
                   A1, 外交部, Ministry of Foreign Affairs, 行政院\n\
                   A2, 國家發展委員會, , 行政院\n\
                   , 無代碼, X, Y\n";
        let p = parse_tw_gov_csv(csv.as_bytes()).unwrap();
        assert_eq!(p.entries.len(), 2);
        assert_eq!(p.entries[0].external_id, "A1");
        assert_eq!(p.entries[0].entity_type, "organization");
        assert_eq!(
            p.entries[0].aliases,
            vec![
                ParsedAlias {
                    alias: "外交部".into(),
                    lang: Some("zh-tw".into())
                },
                ParsedAlias {
                    alias: "Ministry of Foreign Affairs".into(),
                    lang: Some("en".into())
                },
            ]
        );
        assert_eq!(p.entries[1].aliases.len(), 1, "英文名空白不加");
        assert_eq!(p.skipped["缺機關代碼或機關名稱"], 1);
        assert!(
            parse_tw_gov_csv("a,b\n1,2\n".as_bytes()).is_err(),
            "缺欄位要報錯"
        );
    }

    #[test]
    fn wikidata_labels_aliases_multilang() {
        let json = r#"{"entities":{
          "Q1155502":{"id":"Q1155502",
            "labels":{"zh-tw":{"language":"zh-tw","value":"中華人民共和國外交部"},
                      "en":{"language":"en","value":"Ministry of Foreign Affairs of the PRC"}},
            "aliases":{"zh":[{"language":"zh","value":"中國外交部"}],
                       "en":[{"language":"en","value":"FMPRC"}]}},
          "Q404":{"id":"Q404","missing":""}
        }}"#;
        let p = parse_wikidata_json(json.as_bytes(), "organization").unwrap();
        assert_eq!(p.entries.len(), 1);
        let e = &p.entries[0];
        assert_eq!(e.external_id, "Q1155502");
        assert_eq!(e.canonical_name, "中華人民共和國外交部");
        let names: Vec<&str> = e.aliases.iter().map(|a| a.alias.as_str()).collect();
        for want in ["中華人民共和國外交部", "中國外交部", "FMPRC"] {
            assert!(names.contains(&want), "{names:?}");
        }
        assert_eq!(p.skipped["Wikidata missing"], 1);
        // 多個回應組成的陣列（wbgetentities 一次最多 50 個 id）。
        let arr = format!("[{json},{}]", r#"{"entities":{}}"#);
        assert_eq!(
            parse_wikidata_json(arr.as_bytes(), "organization")
                .unwrap()
                .entries
                .len(),
            1
        );
    }

    #[test]
    fn custom_csv_groups_rows_and_rejects_inconsistency() {
        let csv = "external_id,entity_type,canonical_name,alias,lang\n\
                   cn-mfa,organization,中華人民共和國外交部,中共外交部,zh-tw\n\
                   cn-mfa,organization,中華人民共和國外交部,陸外交部,zh-tw\n\
                   x1,person,Someone,,\n";
        let p = parse_custom_csv(csv.as_bytes()).unwrap();
        assert_eq!(p.entries.len(), 2);
        let names: Vec<&str> = p.entries[0]
            .aliases
            .iter()
            .map(|a| a.alias.as_str())
            .collect();
        assert_eq!(names, ["中華人民共和國外交部", "中共外交部", "陸外交部"]);
        assert_eq!(p.entries[1].aliases.len(), 1, "只有 canonical_name");
        let bad = "external_id,entity_type,canonical_name,alias,lang\n\
                   a,organization,A,x,\n\
                   a,person,A,y,\n";
        assert!(parse_custom_csv(bad.as_bytes()).is_err());
    }
}
