//! `ReferenceListStore` 的 PostgreSQL 實作（ADR-018 M-b，migration `0023`）。
//!
//! 語意見 `storage_core::reference_list`。交易寫法同 `ChunkEntityStore::replace_document_mapping`：
//! handle 已綁交易就沿用，否則自開。

use async_trait::async_trait;
use chrono::Utc;
use core_model::EntityType;
use sqlx::Row;
use sqlx::postgres::PgRow;
use storage_core::codec::{decode_enum, encode_enum};
use storage_core::{
    ActivateReport, ImportOutcome, ImportReport, REFERENCE_ALIASES_PER_ENTRY_MAX,
    REFERENCE_FIND_LIMIT_MAX, REFERENCE_LISTS_MAX, REFERENCE_VERSION_LIST_LIMIT_MAX,
    ReferenceAlias, ReferenceEntry, ReferenceEntryInput, ReferenceList, ReferenceListInfo,
    ReferenceListMeta, ReferenceListStore, ReferenceListVersion, ReferenceMatch,
    ReferenceVersionMeta, StorageError, prepare_reference_import, reference_count,
    reference_count_i32, validate_reference_import,
};
use uuid::Uuid;

use crate::error::map_sqlx;

/// 欄位清單是本檔的 `const` 字面量，參數一律 bind，沒有任何外部輸入拼進 SQL。
fn sql(text: String) -> sqlx::AssertSqlSafe<String> {
    sqlx::AssertSqlSafe(text)
}
use crate::store::PostgresCanonicalStore;

/// UNNEST 一次塞幾筆。20 萬筆 entry 分 40 個 statement，單一 bind 陣列不會大到撞協定上限。
const BATCH: usize = 5_000;

const LIST_COLS: &str = "l.id AS l_id, l.name AS l_name, l.source_url AS l_source_url, \
     l.license AS l_license, l.attribution AS l_attribution, l.created_at AS l_created_at, \
     l.updated_at AS l_updated_at";
const VERSION_COLS: &str = "v.id AS v_id, v.list_id AS v_list_id, v.version AS v_version, \
     v.fetched_at AS v_fetched_at, v.source_sha256 AS v_source_sha256, \
     v.key_normalizer AS v_key_normalizer, v.entry_count AS v_entry_count, \
     v.alias_count AS v_alias_count, v.aliases_truncated AS v_aliases_truncated, \
     v.active AS v_active, v.imported_at AS v_imported_at, v.imported_by AS v_imported_by";

fn list_row(row: &PgRow) -> Result<ReferenceList, StorageError> {
    Ok(ReferenceList {
        id: row.try_get("l_id").map_err(map_sqlx)?,
        name: row.try_get("l_name").map_err(map_sqlx)?,
        source_url: row.try_get("l_source_url").map_err(map_sqlx)?,
        license: row.try_get("l_license").map_err(map_sqlx)?,
        attribution: row.try_get("l_attribution").map_err(map_sqlx)?,
        created_at: row.try_get("l_created_at").map_err(map_sqlx)?,
        updated_at: row.try_get("l_updated_at").map_err(map_sqlx)?,
    })
}

fn version_row(row: &PgRow) -> Result<ReferenceListVersion, StorageError> {
    let n = |col: &str| -> Result<u64, StorageError> {
        reference_count(
            i64::from(row.try_get::<i32, _>(col).map_err(map_sqlx)?),
            col,
        )
    };
    Ok(ReferenceListVersion {
        id: row.try_get("v_id").map_err(map_sqlx)?,
        list_id: row.try_get("v_list_id").map_err(map_sqlx)?,
        version: row.try_get("v_version").map_err(map_sqlx)?,
        fetched_at: row.try_get("v_fetched_at").map_err(map_sqlx)?,
        source_sha256: row.try_get("v_source_sha256").map_err(map_sqlx)?,
        key_normalizer: row.try_get("v_key_normalizer").map_err(map_sqlx)?,
        entry_count: n("v_entry_count")?,
        alias_count: n("v_alias_count")?,
        aliases_truncated: n("v_aliases_truncated")?,
        active: row.try_get("v_active").map_err(map_sqlx)?,
        imported_at: row.try_get("v_imported_at").map_err(map_sqlx)?,
        imported_by: row.try_get("v_imported_by").map_err(map_sqlx)?,
    })
}

fn entry_row(row: &PgRow) -> Result<ReferenceEntry, StorageError> {
    let entity_type: String = row.try_get("e_entity_type").map_err(map_sqlx)?;
    Ok(ReferenceEntry {
        id: row.try_get("e_id").map_err(map_sqlx)?,
        version_id: row.try_get("e_version_id").map_err(map_sqlx)?,
        external_id: row.try_get("e_external_id").map_err(map_sqlx)?,
        entity_type: decode_enum(&entity_type, "reference_list_entries.entity_type")?,
        canonical_name: row.try_get("e_canonical_name").map_err(map_sqlx)?,
    })
}

fn alias_row(row: &PgRow) -> Result<ReferenceAlias, StorageError> {
    Ok(ReferenceAlias {
        entry_id: row.try_get("entry_id").map_err(map_sqlx)?,
        alias: row.try_get("alias").map_err(map_sqlx)?,
        lang: row.try_get("lang").map_err(map_sqlx)?,
        normalized_key: row.try_get("normalized_key").map_err(map_sqlx)?,
    })
}

/// 鎖住（必要時先建立）名單列。同一 list 的並行匯入／切換在這裡排隊。
async fn lock_or_create_list(
    conn: &mut sqlx::PgConnection,
    meta: &ReferenceListMeta,
) -> Result<ReferenceList, StorageError> {
    let now = Utc::now();
    sqlx::query(
        r#"
        INSERT INTO reference_lists (id, name, source_url, license, attribution, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $6)
        ON CONFLICT (name) DO NOTHING
        "#,
    )
    .bind(Uuid::now_v7())
    .bind(&meta.name)
    .bind(&meta.source_url)
    .bind(&meta.license)
    .bind(&meta.attribution)
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    lock_list(conn, &meta.name)
        .await?
        .ok_or_else(|| StorageError::Unknown {
            backend: "postgres",
            message: format!("名單 `{}` 建立後讀不到", meta.name),
        })
}

async fn lock_list(
    conn: &mut sqlx::PgConnection,
    name: &str,
) -> Result<Option<ReferenceList>, StorageError> {
    let row = sqlx::query(sql(format!(
        "SELECT {LIST_COLS} FROM reference_lists l WHERE l.name = $1 FOR UPDATE"
    )))
    .bind(name)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    row.as_ref().map(list_row).transpose()
}

async fn active_version(
    conn: &mut sqlx::PgConnection,
    list_id: Uuid,
) -> Result<Option<ReferenceListVersion>, StorageError> {
    let row = sqlx::query(sql(format!(
        "SELECT {VERSION_COLS} FROM reference_list_versions v WHERE v.list_id = $1 AND v.active"
    )))
    .bind(list_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    row.as_ref().map(version_row).transpose()
}

/// 舊 active 設 false、`version_id` 設 true。回傳被換下來的版本標籤。
async fn switch_active(
    conn: &mut sqlx::PgConnection,
    list_id: Uuid,
    version_id: Uuid,
) -> Result<Option<String>, StorageError> {
    let previous: Option<String> = sqlx::query_scalar(
        r#"
        UPDATE reference_list_versions SET active = FALSE
        WHERE list_id = $1 AND active AND id <> $2
        RETURNING version
        "#,
    )
    .bind(list_id)
    .bind(version_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    sqlx::query("UPDATE reference_list_versions SET active = TRUE WHERE id = $1")
        .bind(version_id)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
    Ok(previous)
}

async fn import_in_conn(
    conn: &mut sqlx::PgConnection,
    meta: &ReferenceListMeta,
    version: &ReferenceVersionMeta,
    entries: &[ReferenceEntryInput],
) -> Result<ImportReport, StorageError> {
    let list = lock_or_create_list(conn, meta).await?;

    // 同一 list 已有同一份原始檔 → Unchanged，不寫任何東西。
    let existing = sqlx::query(sql(format!(
        "SELECT {VERSION_COLS} FROM reference_list_versions v \
         WHERE v.list_id = $1 AND v.source_sha256 = $2"
    )))
    .bind(list.id)
    .bind(&version.source_sha256)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    if let Some(row) = existing {
        let v = version_row(&row)?;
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
    let now = Utc::now();
    sqlx::query(
        "UPDATE reference_lists SET source_url = $2, license = $3, attribution = $4, updated_at = $5 \
         WHERE id = $1",
    )
    .bind(list.id)
    .bind(&meta.source_url)
    .bind(&meta.license)
    .bind(&meta.attribution)
    .bind(now)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;

    // 1. 版本列（active = false、計數先填 0）。
    let version_id = Uuid::now_v7();
    sqlx::query(
        r#"
        INSERT INTO reference_list_versions
            (id, list_id, version, fetched_at, source_sha256, key_normalizer,
             entry_count, alias_count, aliases_truncated, active, imported_at, imported_by)
        VALUES ($1, $2, $3, $4, $5, $6, 0, 0, 0, FALSE, $7, $8)
        "#,
    )
    .bind(version_id)
    .bind(list.id)
    .bind(&version.version)
    .bind(version.fetched_at)
    .bind(&version.source_sha256)
    .bind(name_lexicon::KEY_NORMALIZER_VERSION)
    .bind(now)
    .bind(&version.imported_by)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;

    // 2. entries／aliases（UNNEST 批次）。
    for chunk in prepared.entries.chunks(BATCH) {
        let mut ids = Vec::with_capacity(chunk.len());
        let mut external_ids = Vec::with_capacity(chunk.len());
        let mut types = Vec::with_capacity(chunk.len());
        let mut names = Vec::with_capacity(chunk.len());
        let mut alias_entry = Vec::new();
        let mut alias_text = Vec::new();
        let mut alias_lang: Vec<Option<String>> = Vec::new();
        let mut alias_key = Vec::new();
        for entry in chunk {
            let id = Uuid::now_v7();
            ids.push(id);
            external_ids.push(entry.external_id.clone());
            types.push(encode_enum(&entry.entity_type)?);
            names.push(entry.canonical_name.clone());
            for alias in &entry.aliases {
                alias_entry.push(id);
                alias_text.push(alias.alias().to_string());
                alias_lang.push(alias.lang().map(str::to_string));
                alias_key.push(alias.normalized_key().to_string());
            }
        }
        sqlx::query(
            r#"
            INSERT INTO reference_list_entries (id, version_id, external_id, entity_type, canonical_name)
            SELECT i, $1, x, t, n FROM UNNEST($2::uuid[], $3::text[], $4::text[], $5::text[])
                AS u(i, x, t, n)
            "#,
        )
        .bind(version_id)
        .bind(&ids)
        .bind(&external_ids)
        .bind(&types)
        .bind(&names)
        .execute(&mut *conn)
        .await
        .map_err(map_sqlx)?;
        for start in (0..alias_entry.len()).step_by(BATCH) {
            let end = (start + BATCH).min(alias_entry.len());
            sqlx::query(
                r#"
                INSERT INTO reference_list_aliases (entry_id, alias, lang, normalized_key)
                SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::text[])
                "#,
            )
            .bind(&alias_entry[start..end])
            .bind(&alias_text[start..end])
            .bind(&alias_lang[start..end])
            .bind(&alias_key[start..end])
            .execute(&mut *conn)
            .await
            .map_err(map_sqlx)?;
        }
    }

    // 3. 計數：從 DB 數實際寫入的列，和 prepare 的結果對帳；對不上代表寫入路徑有 bug，整批回滾。
    let (entry_count, alias_count): (i64, i64) = sqlx::query_as(
        r#"
        SELECT
            (SELECT count(*) FROM reference_list_entries WHERE version_id = $1),
            (SELECT count(*) FROM reference_list_aliases a
               JOIN reference_list_entries e ON e.id = a.entry_id WHERE e.version_id = $1)
        "#,
    )
    .bind(version_id)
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
        "UPDATE reference_list_versions SET entry_count = $2, alias_count = $3, aliases_truncated = $4 \
         WHERE id = $1",
    )
    .bind(version_id)
    .bind(reference_count_i32(entry_count, "entry_count")?)
    .bind(reference_count_i32(alias_count, "alias_count")?)
    .bind(reference_count_i32(
        prepared.aliases_truncated,
        "aliases_truncated",
    )?)
    .execute(&mut *conn)
    .await
    .map_err(map_sqlx)?;

    // 4. 切換 active。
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
    conn: &mut sqlx::PgConnection,
    list_name: &str,
    version: &str,
) -> Result<ActivateReport, StorageError> {
    let list = lock_list(conn, list_name)
        .await?
        .ok_or_else(|| StorageError::NotFound {
            message: format!("名單 `{list_name}` 不存在"),
        })?;
    let row = sqlx::query(sql(format!(
        "SELECT {VERSION_COLS} FROM reference_list_versions v WHERE v.list_id = $1 AND v.version = $2"
    )))
    .bind(list.id)
    .bind(version)
    .fetch_optional(&mut *conn)
    .await
    .map_err(map_sqlx)?;
    let Some(row) = row else {
        return Err(StorageError::NotFound {
            message: format!("名單 `{list_name}` 沒有版本 `{version}`"),
        });
    };
    let target = version_row(&row)?;
    if target.active {
        return Ok(ActivateReport {
            list_name: list.name,
            activated: target,
            previous_active_version: None,
        });
    }
    let previous = switch_active(conn, list.id, target.id).await?;
    let activated = active_version(conn, list.id)
        .await?
        .ok_or_else(|| StorageError::Unknown {
            backend: "postgres",
            message: "切換 active 後讀不到 active 版本".into(),
        })?;
    Ok(ActivateReport {
        list_name: list.name,
        activated,
        previous_active_version: previous,
    })
}

/// 交易寫法同 `replace_document_mapping`：已綁交易就沿用，否則自開；`$body` 拿到 `conn`。
macro_rules! in_tx {
    ($store:expr, |$conn:ident| $body:expr) => {{
        let mut own_tx = match &$store.tx {
            Some(_) => None,
            None => Some($store.pool.begin().await.map_err(map_sqlx)?),
        };
        let mut bound = match &$store.tx {
            Some(tx) => Some(tx.lock().await),
            None => None,
        };
        let $conn: &mut sqlx::PgConnection = match (&mut own_tx, &mut bound) {
            (Some(tx), _) => tx,
            (None, Some(guard)) => guard,
            (None, None) => unreachable!("tx 與 own_tx 恰有一個"),
        };
        // 失敗時 own_tx 在 return 時 drop → 回滾。
        let out = $body.await?;
        drop(bound);
        if let Some(tx) = own_tx {
            tx.commit().await.map_err(map_sqlx)?;
        }
        Ok(out)
    }};
}

#[async_trait]
impl ReferenceListStore for PostgresCanonicalStore {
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
            JOIN reference_list_versions v ON v.id = e.version_id AND v.active
            JOIN reference_lists l ON l.id = v.list_id
            WHERE a.normalized_key = $1
              AND ($2::text IS NULL OR e.entity_type = $2)
            ORDER BY l.name ASC, e.external_id ASC
            LIMIT $3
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
        if matches.is_empty() {
            return Ok(matches);
        }
        let ids: Vec<Uuid> = matches.iter().map(|m| m.entry.id).collect();
        let alias_rows = sqlx::query(
            r#"
            SELECT entry_id, alias, lang, normalized_key
            FROM reference_list_aliases
            WHERE entry_id = ANY($1)
            ORDER BY entry_id ASC, normalized_key ASC
            "#,
        )
        .bind(&ids)
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        for row in &alias_rows {
            let alias = alias_row(row)?;
            if let Some(m) = matches.iter_mut().find(|m| m.entry.id == alias.entry_id) {
                m.aliases.push(alias);
            }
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
            LEFT JOIN reference_list_versions v ON v.list_id = l.id AND v.active
            ORDER BY l.name ASC
            LIMIT $1
            "#
        )))
        .bind(i64::from(REFERENCE_LISTS_MAX))
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter()
            .map(|row| {
                let has_active: bool = row.try_get("has_active").map_err(map_sqlx)?;
                Ok(ReferenceListInfo {
                    list: list_row(row)?,
                    active_version: if has_active {
                        Some(version_row(row)?)
                    } else {
                        None
                    },
                    version_count: reference_count(
                        row.try_get("version_count").map_err(map_sqlx)?,
                        "version_count",
                    )?,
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
        let exists: Option<Uuid> =
            sqlx::query_scalar("SELECT id FROM reference_lists WHERE name = $1")
                .bind(list_name)
                .fetch_optional(conn.as_mut())
                .await
                .map_err(map_sqlx)?;
        let Some(list_id) = exists else {
            return Err(StorageError::NotFound {
                message: format!("名單 `{list_name}` 不存在"),
            });
        };
        let rows = sqlx::query(sql(format!(
            "SELECT {VERSION_COLS} FROM reference_list_versions v WHERE v.list_id = $1 \
             ORDER BY v.imported_at DESC, v.id DESC LIMIT $2"
        )))
        .bind(list_id)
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
            r#"
            SELECT entry_id, alias, lang, normalized_key
            FROM reference_list_aliases
            WHERE entry_id = $1
            ORDER BY normalized_key ASC
            LIMIT $2
            "#,
        )
        .bind(entry_id)
        .bind(i64::from(limit.clamp(1, max)))
        .fetch_all(conn.as_mut())
        .await
        .map_err(map_sqlx)?;
        rows.iter().map(alias_row).collect()
    }
}
