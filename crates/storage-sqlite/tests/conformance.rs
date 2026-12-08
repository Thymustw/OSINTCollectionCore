use std::path::PathBuf;

use storage_core::conformance::{
    assert_candidate_natural_key, assert_collection_member_links_atomic,
    assert_connector_run_state_partial_update, assert_embedded_health,
    assert_event_outbox_contract, assert_evidence_collections, assert_jobs_purge,
    assert_list_sources_by_entity, assert_reclaim_orphan_collect_runs, assert_reclaim_orphan_jobs,
    assert_relational_round_trip, assert_transactional_contract, find_workspace_root,
};
use storage_sqlite::SqliteEmbeddedStore;

#[tokio::test]
async fn sqlite_embedded_conformance() {
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-conformance-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    assert_embedded_health(&store)
        .await
        .expect("embedded health");
    assert_relational_round_trip(&store)
        .await
        .expect("relational round-trip");
    assert_transactional_contract(&store, "sqlite")
        .await
        .expect("transactional contract");
    assert_event_outbox_contract(&store, "sqlite")
        .await
        .expect("event outbox contract");
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

#[tokio::test]
async fn sqlite_list_sources_by_entity_dedup_and_empty() {
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-sources-by-entity-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    assert_list_sources_by_entity(&store)
        .await
        .expect("list_sources_by_entity：多 source 去重 + 無關聯回空");
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

#[tokio::test]
async fn sqlite_evidence_collections_many_to_many() {
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-evidence-collections-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    assert_evidence_collections(&store)
        .await
        .expect("evidence ↔ collections 多對多寫入／反查／unlink／刪文件清關聯");
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

/// 開一個一次性的 SQLite 檔，跑完 `check` 後把三個檔都刪掉（測試只刪自己建立的東西）。
async fn with_temp_store<F, Fut>(label: &str, check: F)
where
    F: FnOnce(SqliteEmbeddedStore) -> Fut,
    Fut: std::future::Future<Output = SqliteEmbeddedStore>,
{
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-{label}-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    let store = check(store).await;
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

#[tokio::test]
async fn sqlite_connector_run_state_partial_update_does_not_clobber_patch() {
    with_temp_store("run-state", |store| async move {
        assert_connector_run_state_partial_update(&store)
            .await
            .expect("update_connector_run_state 不得蓋掉 enabled/schedule");
        store
    })
    .await;
}

#[tokio::test]
async fn sqlite_collection_member_links_are_atomic() {
    with_temp_store("member-links", |store| async move {
        assert_collection_member_links_atomic(&store)
            .await
            .expect("集合批次關聯：一筆無效整批不寫入");
        store
    })
    .await;
}

#[tokio::test]
async fn sqlite_candidate_natural_key_dedups_rediscovery() {
    with_temp_store("candidate-nk", |store| async move {
        assert_candidate_natural_key(&store)
            .await
            .expect("candidate 自然鍵：重跑不新增、被拒不復活、只附加證據");
        store
    })
    .await;
}

#[tokio::test]
async fn sqlite_jobs_purge_only_deletes_matching_terminal_rows() {
    with_temp_store("jobs-purge", |store| async move {
        assert_jobs_purge(&store)
            .await
            .expect("purge_jobs：只刪 collect+failed+夠舊，limit／非終態／count 對得上");
        store
    })
    .await;
}

#[tokio::test]
async fn sqlite_reclaim_orphan_collect_runs_marks_failed_and_idle() {
    with_temp_store("reclaim-orphan", |store| async move {
        assert_reclaim_orphan_collect_runs(&store)
            .await
            .expect("reclaim：running collect job → failed（completed_at／固定 error）、running connector → idle（error_count 不動）");
        store
    })
    .await;
}

#[tokio::test]
async fn sqlite_reclaim_orphan_jobs_only_touches_given_running_types() {
    with_temp_store("reclaim-orphan-jobs", |store| async move {
        assert_reclaim_orphan_jobs(&store)
            .await
            .expect("reclaim_orphan_jobs：指定類型的 running → failed，其他不動");
        store
    })
    .await;
}

#[tokio::test]
async fn sqlite_chunk_store_contract() {
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-chunks-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    let result = storage_core::conformance::assert_chunk_store(&store).await;
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    result.expect("chunk store：整批取代／重切縮短／冪等／輸入檢查／FK CASCADE");
}

#[tokio::test]
async fn sqlite_chunk_entity_store_contract() {
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-cooc-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    let result = storage_core::conformance::assert_chunk_entity_store(&store).await;
    // 單寫者下的並發語意（BEGIN IMMEDIATE 排隊）也順便驗：計數正確、重送冪等。
    let concurrent = match result {
        Ok(()) => storage_core::conformance::assert_chunk_entity_concurrent(&store, 3).await,
        Err(err) => Err(err),
    };
    // ADR-016 D9 M4-2：外部交易（不再 BEGIN IMMEDIATE）＋outbox 的原子性與並發。
    // SQLite 重點是外部交易升級寫鎖時會不會回 SQLITE_BUSY。
    let concurrent = match concurrent {
        Ok(()) => {
            storage_core::conformance::assert_chunk_entity_transactional(&store, "sqlite").await
        }
        Err(err) => Err(err),
    };
    let concurrent = match concurrent {
        Ok(()) => storage_core::conformance::assert_chunk_entity_concurrent_in_tx(&store, 3).await,
        Err(err) => Err(err),
    };
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    concurrent.expect("chunk entity store：diff-replace 計數／冪等／clear／輸入檢查／分頁／對帳／CASCADE 不減計數／並發／交易＋outbox");
}

/// ADR-018 M-b：同 postgres 版，另驗 SQLite 的 partial unique index（`WHERE active = 1`）。
#[tokio::test]
async fn sqlite_reference_list_store_contract() {
    let root = find_workspace_root().expect("workspace root");
    let path: PathBuf = root.join(format!(
        "var/osint-reflist-{}.sqlite",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let store = SqliteEmbeddedStore::connect(&path)
        .await
        .expect("開 SQLite");
    store.migrate().await.expect("migrate");
    let result = storage_core::conformance::assert_reference_list_store(&store).await;
    // 繞過 adapter 直接把同 list 的版本全設 active → partial unique index 要擋下。
    let second_active = async {
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", path.display()))
            .await
            .expect("另開連線");
        let r = sqlx::query(
            "UPDATE reference_list_versions SET active = 1 \
             WHERE list_id = (SELECT list_id FROM reference_list_versions LIMIT 1)",
        )
        .execute(&pool)
        .await;
        pool.close().await;
        r
    }
    .await;
    drop(store);
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    result.expect(
        "reference list store：匯入／Unchanged／新版本／中途失敗回滾／切回舊版／繁簡同 key",
    );
    let err = second_active.expect_err("兩個 active 應被 reference_list_versions_one_active 擋下");
    assert!(err.to_string().contains("UNIQUE"), "{err}");
}
