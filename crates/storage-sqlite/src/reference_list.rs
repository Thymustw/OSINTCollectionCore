//! `ReferenceListStore` 的 SQLite 實作（ADR-018 M-b，migration `0023`）。語意同 postgres 版。
//!
//! 差異：
//! - 自開交易用 `BEGIN IMMEDIATE`（理由見 `SqliteEmbeddedStore::begin`）；單寫者，不需要 `FOR UPDATE`。
//! - 逐列 INSERT（SQLite 沒有 UNNEST；同一交易內逐列寫入是 SQLite 的正常寫法，不是逐列 commit）。
//! - 時間存 RFC3339 毫秒字串（固定格式，字串排序 = 時間排序）。

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, Utc};
use core_model::EntityType;
use sqlx::Row;
use sqlx::sqlite::SqliteRow;
use storage_core::codec::{decode_enum, encode_enum};
use storage_core::{
    ActivateReport, ImportOutcome, ImportReport, REFERENCE_ALIASES_PER_ENTRY_MAX,
    REFERENCE_FIND_LIMIT_MAX, REFERENCE_LISTS_MAX, REFERENCE_VERSION_LIST_LIMIT_MAX,
    ReferenceAlias, ReferenceEntry, ReferenceEntryInput, ReferenceList, ReferenceListInfo,
    ReferenceListMeta, ReferenceListStore, ReferenceListVersion, ReferenceMatch,
    ReferenceVersionMeta, StorageError, prepare_reference_import, reference_count,
    validate_reference_import,
};
use uuid::Uuid;

use crate::error::map_sqlx;
use crate::store::SqliteEmbeddedStore;

/// 欄位清單是本檔的 `const` 字面量，參數一律 bind，沒有任何外部輸入拼進 SQL。
fn sql(text: String) -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(text)
}

fn ts(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn parse_ts(raw: &str, col: &str) -> Result<DateTime<Utc>, StorageError> {
    DateTime::parse_from_rfc3339(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| StorageError::CorruptionSuspected {
            message: format!("欄位 `{col}` 不是 RFC3339 時間：{err}"),
        })
}

fn parse_uuid(raw: &str, col: &str) -> Result<Uuid, StorageError> {
    Uuid::parse_str(raw).map_err(|err| StorageError::CorruptionSuspected {
        message: format!("{col} `{raw}` 不是 UUID：{err}"),
    })
}

const LIST_COLS: &str = "l.id AS l_id, l.name AS l_name, l.source_url AS l_source_url, \
     l.license AS l_license, l.attribution AS l_attribution, l.created_at AS l_created_at, \
     l.updated_at AS l_updated_at";
const VERSION_COLS: &str = "v.id AS v_id, v.list_id AS v_list_id, v.version AS v_version, \
     v.fetched_at AS v_fetched_at, v.source_sha256 AS v_source_sha256, \
     v.key_normalizer AS v_key_normalizer, v.entry_count AS v_entry_count, \
     v.alias_count AS v_alias_count, v.aliases_truncated AS v_aliases_truncated, \
     v.active AS v_active, v.imported_at AS v_imported_at, v.imported_by AS v_imported_by";

fn s(row: &SqliteRow, col: &str) -> Result<String, StorageError> {
    row.try_get::<String, _>(col).map_err(map_sqlx)
}

fn n(row: &SqliteRow, col: &str) -> Result<i64, StorageError> {
    row.try_get::<i64, _>(col).map_err(map_sqlx)
}

fn list_row(row: &SqliteRow) -> Result<ReferenceList, StorageError> {
    Ok(ReferenceList {
        id: parse_uuid(&s(row, "l_id")?, "reference_lists.id")?,
        name: s(row, "l_name")?,
        source_url: s(row, "l_source_url")?,
        license: s(row, "l_license")?,
        attribution: s(row, "l_attribution")?,
        created_at: parse_ts(&s(row, "l_created_at")?, "reference_lists.created_at")?,
        updated_at: parse_ts(&s(row, "l_updated_at")?, "reference_lists.updated_at")?,
    })
}

fn version_row(row: &SqliteRow) -> Result<ReferenceListVersion, StorageError> {
    Ok(ReferenceListVersion {
        id: parse_uuid(&s(row, "v_id")?, "reference_list_versions.id")?,
        list_id: parse_uuid(&s(row, "v_list_id")?, "reference_list_versions.list_id")?,
        version: s(row, "v_version")?,
        fetched_at: parse_ts(
            &s(row, "v_fetched_at")?,
            "reference_list_versions.fetched_at",
        )?,
        source_sha256: s(row, "v_source_sha256")?,
        key_normalizer: s(row, "v_key_normalizer")?,
        entry_count: reference_count(n(row, "v_entry_count")?, "entry_count")?,
        alias_count: reference_count(n(row, "v_alias_count")?, "alias_count")?,
        aliases_truncated: reference_count(n(row, "v_aliases_truncated")?, "aliases_truncated")?,
        active: n(row, "v_active")? != 0,
        imported_at: parse_ts(
            &s(row, "v_imported_at")?,
            "reference_list_versions.imported_at",
        )?,
        imported_by: s(row, "v_imported_by")?,
    })
}

fn entry_row(row: &SqliteRow) -> Result<ReferenceEntry, StorageError> {
    Ok(ReferenceEntry {
        id: parse_uuid(&s(row, "e_id")?, "reference_list_entries.id")?,
        version_id: parse_uuid(
            &s(row, "e_version_id")?,
            "reference_list_entries.version_id",
        )?,
        external_id: s(row, "e_external_id")?,
        entity_type: decode_enum(
            &s(row, "e_entity_type")?,
            "reference_list_entries.entity_type",
        )?,
        canonical_name: s(row, "e_canonical_name")?,
    })
}

fn alias_row(row: &SqliteRow) -> Result<ReferenceAlias, StorageError> {
    Ok(ReferenceAlias {
        entry_id: parse_uuid(&s(row, "entry_id")?, "reference_list_aliases.entry_id")?,
        alias: s(row, "alias")?,
        lang: row.try_get::<Option<String>, _>("lang").map_err(map_sqlx)?,
        normalized_key: s(row, "normalized_key")?,
    })
}

async fn find_list(
    conn: &mut sqlx::SqliteConnection,
    name: &str,
) -> Result<Option<ReferenceList>, StorageError> {
    let row = sqlx::query(sql(format!(
        "SELECT {LIST_COLS} FROM reference_lists l WHERE l.name = ?1"
    )))
    .bind(name)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    row.as_ref().map(list_row).transpose()
}

async fn version_by(
    conn: &mut sqlx::SqliteConnection,
    list_id: Uuid,
    column: &'static str,
    value: &str,
) -> Result<Option<ReferenceListVersion>, StorageError> {
    // column 只會是本檔寫死的 "source_sha256"／"version"。
    let row = sqlx::query(sql(format!(
        "SELECT {VERSION_COLS} FROM reference_list_versions v WHERE v.list_id = ?1 AND v.{column} = ?2"
    )))
    .bind(list_id.to_string())
    .bind(value)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    row.as_ref().map(version_row).transpose()
}

async fn switch_active(
    conn: &mut sqlx::SqliteConnection,
    list_id: Uuid,
    version_id: Uuid,
) -> Result<Option<String>, StorageError> {
    let previous: Option<String> = sqlx::query_scalar(
        r#"
        UPDATE reference_list_versions SET active = 0
        WHERE list_id = ?1 AND active = 1 AND id <> ?2
        RETURNING version
        "#,
    )
    .bind(list_id.to_string())
    .bind(version_id.to_string())
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    sqlx::query("UPDATE reference_list_versions SET active = 1 WHERE id = ?1")
        .bind(version_id.to_string())
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    Ok(previous)
}

async fn import_in_conn(
    conn: &mut sqlx::SqliteConnection,
    meta: &ReferenceListMeta,
    version: &ReferenceVersionMeta,
    entries: &[ReferenceEntryInput],
) -> Result<ImportReport, StorageError> {
    let now = ts(Utc::now());
    sqlx::query(
        r#"
        INSERT INTO reference_lists (id, name, source_url, license, attribution, created_at, updated_at)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)
        ON CONFLICT (name) DO NOTHING
        "#,
    )
    .bind(Uuid::now_v7().to_string())
    .bind(&meta.name)
    .bind(&meta.source_url)
    .bind(&meta.license)
    .bind(&meta.attribution)
    .bind(&now)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    let list = find_list(conn, &meta.name)
        .await?
        .ok_or_else(|| StorageError::Unknown {
            backend: "sqlite",
            message: format!("名單 `{}` 建立後讀不到", meta.name),
        })?;

    if let Some(v) = version_by(conn, list.id, "source_sha256", &version.source_sha256).await? {
        return Ok(ImportReport {
            outcome: ImportOutcome::Unchanged,
            list_id: list.id,
            list_name: list.name,
            version_id: v.id,
            version: v.version,
            source_sha256: v.source_sha256,
            entry_count: v.entry_count,
            alias_count: v.alias_count,
            aliases_truncated: v.aliases_truncated,
            aliases_merged: 0,
            aliases_dropped_empty: 0,
            active: v.active,
            previous_active_version: None,
        });
    }

    let prepared = prepare_reference_import(entries);
    sqlx::query(
        "UPDATE reference_lists SET source_url = ?2, license = ?3, attribution = ?4, updated_at = ?5 \
         WHERE id = ?1",
    )
    .bind(list.id.to_string())
    .bind(&meta.source_url)
    .bind(&meta.license)
    .bind(&meta.attribution)
    .bind(&now)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;

    let version_id = Uuid::now_v7();
    sqlx::query(
        r#"
        INSERT INTO reference_list_versions
            (id, list_id, version, fetched_at, source_sha256, key_normalizer,
             entry_count, alias_count, aliases_truncated, active, imported_at, imported_by)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, 0, 0, 0, ?7, ?8)
        "#,
    )
    .bind(version_id.to_string())
    .bind(list.id.to_string())
    .bind(&version.version)
    .bind(ts(version.fetched_at))
    .bind(&version.source_sha256)
    .bind(name_lexicon::KEY_NORMALIZER_VERSION)
    .bind(&now)
    .bind(&version.imported_by)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;

    for entry in &prepared.entries {
        let entry_id = Uuid::now_v7().to_string();
        sqlx::query(
            "INSERT INTO reference_list_entries (id, version_id, external_id, entity_type, canonical_name) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(&entry_id)
        .bind(version_id.to_string())
        .bind(&entry.external_id)
        .bind(encode_enum(&entry.entity_type)?)
        .bind(&entry.canonical_name)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
        for alias in &entry.aliases {
            sqlx::query(
                "INSERT INTO reference_list_aliases (entry_id, alias, lang, normalized_key) \
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .bind(&entry_id)
            .bind(alias.alias())
            .bind(alias.lang())
            .bind(alias.normalized_key())
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
    }

    let (entry_count, alias_count): (i64, i64) = sqlx::query_as(
        r#"
        SELECT
            (SELECT count(*) FROM reference_list_entries WHERE version_id = ?1),
            (SELECT count(*) FROM reference_list_aliases a
               JOIN reference_list_entries e ON e.id = a.entry_id WHERE e.version_id = ?1)
        "#,
    )
    .bind(version_id.to_string())
    .fetch_one(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    let entry_count = reference_count(entry_count, "entry_count")?;
    let alias_count = reference_count(alias_count, "alias_count")?;
    if entry_count != prepared.entries.len() as u64 || alias_count != prepared.alias_count {
        return Err(StorageError::CorruptionSuspected {
            message: format!(
                "名單 `{}` 版本 `{}` 寫入後計數不符：entries {entry_count}／預期 {}、aliases {alias_count}／預期 {}。已回滾",
                list.name,
                version.version,
                prepared.entries.len(),
                prepared.alias_count
            ),
        });
    }
    sqlx::query(
        "UPDATE reference_list_versions SET entry_count = ?2, alias_count = ?3, aliases_truncated = ?4 \
         WHERE id = ?1",
    )
    .bind(version_id.to_string())
    .bind(i64::try_from(entry_count).unwrap_or(i64::MAX))
    .bind(i64::try_from(alias_count).unwrap_or(i64::MAX))
    .bind(i64::try_from(prepared.aliases_truncated).unwrap_or(i64::MAX))
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;

    let previous = switch_active(conn, list.id, version_id).await?;
    Ok(ImportReport {
        outcome: ImportOutcome::Imported,
        list_id: list.id,
        list_name: list.name,
        version_id,
        version: version.version.clone(),
        source_sha256: version.source_sha256.clone(),
        entry_count,
        alias_count,
        aliases_truncated: prepared.aliases_truncated,
        aliases_merged: prepared.aliases_merged,
        aliases_dropped_empty: prepared.aliases_dropped_empty,
        active: true,
        previous_active_version: previous,
    })
}

async fn activate_in_conn(
    conn: &mut sqlx::SqliteConnection,
    list_name: &str,
    version: &str,
) -> Result<ActivateReport, StorageError> {
    let list = find_list(conn, list_name)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!("名單 `{list_name}` 不存在"),
        })?;
    let target = version_by(conn, list.id, "version", version)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!("名單 `{list_name}` 沒有版本 `{version}`"),
        })?;
    if target.active {
        return Ok(ActivateReport {
            list_name: list.name,
            activated: target,
            previous_active_version: None,
        });
    }
    let previous = switch_active(conn, list.id, target.id).await?;
    let activated = version_by(conn, list.id, "version", version)
        .await?
        .ok_or_else(|| StorageError::Unknown {
            backend: "sqlite",
            message: "切換 active 後讀不到版本".into(),
        })?;
    Ok(ActivateReport {
        list_name: list.name,
        activated,
        previous_active_version: previous,
    })
}

/// 同 postgres 版：已綁交易就沿用，否則自開 `BEGIN IMMEDIATE`；失敗時自開的交易 drop 即回滾。
macro_rules! in_tx {
    ($store:expr, |$conn:ident| $body:expr) => {{
        let mut own_tx = match &$store.tx {
            Some(_) => None,
            None => Some(
                $store
                    .pool
                    .begin_with("BEGIN IMMEDIATE")
                    .await
                    .map_err(map_sqlx)?,
            ),
        };
        let mut bound = match &$store.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let $conn: &mut sqlx::SqliteConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        let out = $body.await?;
        drop(bound);
        if let Some(tx) = own_tx {
            tx.commit().await.map_err(map_sqlx)?;
        }
        Ok(out)
    }};
}

#[async_trait]
impl ReferenceListStore for SqliteEmbeddedStore {
    async fn import_version(
        &self,
        list: &ReferenceListMeta,
        version: &ReferenceVersionMeta,
        entries: &[ReferenceEntryInput],
    ) -> Result<ImportReport, StorageError> {
        validate_reference_import(list, version, entries)?;
        in_tx!(self, |conn| import_in_conn(conn, list, version, entries))
    }

    async fn activate_version(
        &self,
        list_name: &str,
        version: &str,
    ) -> Result<ActivateReport, StorageError> {
        in_tx!(self, |conn| activate_in_conn(conn, list_name, version))
    }

    async fn find_entries_by_normalized_key(
        &self,
        key: &str,
        entity_type: Option<EntityType>,
        limit: u32,
    ) -> Result<Vec<ReferenceMatch>, StorageError> {
        if key.is_empty() {
            return Ok(Vec::new());
        }
        let entity_type = entity_type.map(|t| encode_enum(&t)).transpose()?;
        let mut conn = self.conn().await?;
        let rows = sqlx::query(sql(format!(
            r#"
            SELECT {LIST_COLS}, {VERSION_COLS},
                   e.id AS e_id, e.version_id AS e_version_id, e.external_id AS e_external_id,
                   e.entity_type AS e_entity_type, e.canonical_name AS e_canonical_name
            FROM reference_list_aliases a
            JOIN reference_list_entries e ON e.id = a.entry_id
            JOIN reference_list_versions v ON v.id = e.version_id AND v.active = 1
            JOIN reference_lists l ON l.id = v.list_id
            WHERE a.normalized_key = ?1
              AND (?2 IS NULL OR e.entity_type = ?2)
            ORDER BY l.name ASC, e.external_id ASC
            LIMIT ?3
            "#
        )))
        .bind(key)
        .bind(entity_type)
        .bind(i64::from(limit.clamp(1, REFERENCE_FIND_LIMIT_MAX)))
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        let mut matches = Vec::with_capacity(rows.len());
        for row in &rows {
            matches.push(ReferenceMatch {
                entry: entry_row(row)?,
                aliases: Vec::new(),
                list: list_row(row)?,
                version: version_row(row)?,
            });
        }
        // 命中數 ≤ 100，逐筆讀別名（SQLite 沒有陣列參數）。
        for m in &mut matches {
            let rows = sqlx::query(
                "SELECT entry_id, alias, lang, normalized_key FROM reference_list_aliases \
                 WHERE entry_id = ?1 ORDER BY normalized_key ASC",
            )
            .bind(m.entry.id.to_string())
            .fetch_all(conn.as_mut())
            .await
            .map_err(map_sqlx)?;
            m.aliases = rows.iter().map(alias_row).collect::<Result<_, _>>()?;
        }
        Ok(matches)
    }

    async fn list_reference_lists(&self) -> Result<Vec<ReferenceListInfo>, StorageError> {
        let mut conn = self.conn().await?;
        let rows = sqlx::query(sql(format!(
            r#"
            SELECT {LIST_COLS},
                   (SELECT count(*) FROM reference_list_versions c WHERE c.list_id = l.id) AS version_count,
                   v.id IS NOT NULL AS has_active,
                   {VERSION_COLS}
            FROM reference_lists l
            LEFT JOIN reference_list_versions v ON v.list_id = l.id AND v.active = 1
            ORDER BY l.name ASC
            LIMIT ?1
            "#
        )))
        .bind(i64::from(REFERENCE_LISTS_MAX))
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| {
                Ok(ReferenceListInfo {
                    list: list_row(row)?,
                    active_version: if n(row, "has_active")? != 0 {
                        Some(version_row(row)?)
                    } else {
                        None
                    },
                    version_count: reference_count(n(row, "version_count")?, "version_count")?,
                })
            })
            .collect()
    }

    async fn list_reference_versions(
        &self,
        list_name: &str,
        limit: u32,
    ) -> Result<Vec<ReferenceListVersion>, StorageError> {
        let mut conn = self.conn().await?;
        let list =
            find_list(conn.as_mut(), list_name)
                .await?
                .ok_or_else(|| StorageError::NotFound {
                    message: format!("名單 `{list_name}` 不存在"),
                })?;
        let rows = sqlx::query(sql(format!(
            "SELECT {VERSION_COLS} FROM reference_list_versions v WHERE v.list_id = ?1 \
             ORDER BY v.imported_at DESC, v.id DESC LIMIT ?2"
        )))
        .bind(list.id.to_string())
        .bind(i64::from(limit.clamp(1, REFERENCE_VERSION_LIST_LIMIT_MAX)))
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(version_row).collect()
    }

    async fn get_entry_aliases(
        &self,
        entry_id: Uuid,
        limit: u32,
    ) -> Result<Vec<ReferenceAlias>, StorageError> {
        let max = u32::try_from(REFERENCE_ALIASES_PER_ENTRY_MAX).unwrap_or(u32::MAX);
        let mut conn = self.conn().await?;
        let rows = sqlx::query(
            "SELECT entry_id, alias, lang, normalized_key FROM reference_list_aliases \
             WHERE entry_id = ?1 ORDER BY normalized_key ASC LIMIT ?2",
        )
        .bind(entry_id.to_string())
        .bind(i64::from(limit.clamp(1, max)))
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(alias_row).collect()
    }
}
