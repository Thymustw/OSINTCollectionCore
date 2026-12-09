use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::enums::EntityType;
use crate::ids::EntityId;

/// 顯示名稱類 Entity（Person／Organization／ThreatActor／Malware 等）的 `normalized_name` 規則：
/// 空白（含全形空白、換行、tab）壓成單一半形空格，再 `to_lowercase`。
///
/// 刻意**不**做更多（不去頭銜、不轉拼音、不轉簡繁、不刪標點）：那些需要語境判斷。
///
/// 這是**唯一**定義。entity-worker（抽取）、stix-adapter（匯入）寫入 `normalized_name`、
/// resolver 的名單方法（ADR-018 M-c）反查 `(entity_type, normalized_name)` 都用這一支——
/// 三邊各寫一份的話，規則一漂移，反查就**靜默查不到**（完全相等比對，不會報錯）。
/// 改規則等於改 Entity 的自然鍵，既有資料要一起重算。
#[must_use]
pub fn normalize_person_or_org(raw: &str) -> String {
    raw.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Entity（SPEC §10）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Entity {
    pub id: EntityId,
    pub entity_type: EntityType,
    pub name: String,
    pub normalized_name: String,
    pub description: Option<String>,
    pub confidence: f64,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    /// 這個 Entity 是否已被 merge 併掉。`Some(survivor_id)` = 已併掉，指向留下來的
    /// canonical Entity；`None` = 仍是獨立實體。
    ///
    /// merge 不刪除被併掉的 Entity 列——`resolution_candidates`／`entity_extractions`
    /// 都有 FK 指向 `entities(id)`（無 `ON DELETE CASCADE`），刪除會違反外鍵；
    /// 且 undo 需要這一列存在才能把參照寫回去。查詢一般 Entity 列表時應該過濾掉
    /// `merged_into IS NOT NULL` 的列（那是之後 API 層的責任，這裡只提供欄位）。
    pub merged_into: Option<EntityId>,
    pub attributes: Value,
}

#[cfg(test)]
mod tests {
    use super::normalize_person_or_org;

    #[test]
    fn normalize_person_or_org_collapses_whitespace_and_lowercases() {
        assert_eq!(normalize_person_or_org("  Fancy\t Bear\n"), "fancy bear");
        assert_eq!(normalize_person_or_org("APT28"), "apt28");
        assert_eq!(
            normalize_person_or_org("中國\u{3000}外交部"),
            "中國 外交部",
            "全形空白也是空白"
        );
        // 不刪標點、不轉簡繁：這兩件事是 name_lexicon::normalize_key 的工作。
        assert_eq!(normalize_person_or_org("APT-28"), "apt-28");
        assert_eq!(normalize_person_or_org("國家安全部"), "國家安全部");
    }
}
