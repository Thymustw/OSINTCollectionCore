use storage_core::conformance::{
    OutboxContractTracker, assert_candidate_discovery_concurrent, assert_candidate_natural_key,
    assert_canonical_health, assert_collection_member_links_atomic,
    assert_connector_run_state_partial_update, assert_event_outbox_contract_tracked,
    assert_evidence_collections, assert_jobs_purge, assert_list_sources_by_entity,
    assert_reclaim_orphan_collect_runs, assert_reclaim_orphan_jobs,
    assert_relational_round_trip_with_enabled_hook, assert_transactional_contract,
    load_workspace_dotenv,
};
use storage_postgres::{
    CleanupOutboxConformanceOnDrop, DisableConnectorsOnDrop, PostgresCanonicalStore, TestDatabase,
};

/// 一次性 DB（KNOWN_GAPS §26）。回傳的 `_db` 必須活到測試結束，drop 時才刪 DB；
/// DSN 給 DisableConnectorsOnDrop／CleanupOutboxConformanceOnDrop 用。
/// TestDatabase 只對本機 Postgres 建立，並已跑完 migration。
async fn connect() -> (PostgresCanonicalStore, String, TestDatabase) {
    load_workspace_dotenv();
    let db = TestDatabase::create().await;
    let store = db.store().clone();
    let dsn = db.dsn().to_string();
    (store, dsn, db)
}

#[tokio::test]
async fn postgres_canonical_conformance() {
    let (store, dsn, _db) = connect().await;
    assert_canonical_health(&store)
        .await
        .expect("canonical health");
    // 這支會暫時寫 enabled=true 且有 schedule 的 connector 驗 list_enabled_connectors。
    // 函式結尾才停用，panic 時不會跑；guard 在 Drop（含 panic）時停用。
    let guard = DisableConnectorsOnDrop::from_dsn(&dsn);
    assert_relational_round_trip_with_enabled_hook(&store, |id| guard.track(id))
        .await
        .expect("relational round-trip");
    assert_transactional_contract(&store, "postgres")
        .await
        .expect("transactional contract");
    let outbox_tracker = OutboxContractTracker::default();
    let _outbox_guard = CleanupOutboxConformanceOnDrop::new(
        &dsn,
        outbox_tracker.outbox_ids.clone(),
        outbox_tracker.entity_ids.clone(),
    );
    assert_event_outbox_contract_tracked(&store, "postgres", &outbox_tracker)
        .await
        .expect("event outbox contract");
}

#[tokio::test]
async fn postgres_list_sources_by_entity_dedup_and_empty() {
    let (store, _dsn, _db) = connect().await;
    assert_list_sources_by_entity(&store)
        .await
        .expect("list_sources_by_entity：多 source 去重 + 無關聯回空");
}

#[tokio::test]
async fn postgres_evidence_collections_many_to_many() {
    let (store, _dsn, _db) = connect().await;
    assert_evidence_collections(&store)
        .await
        .expect("evidence ↔ collections 多對多寫入／反查／unlink／刪文件清關聯");
}

#[tokio::test]
async fn postgres_collection_member_links_are_atomic() {
    let (store, _dsn, _db) = connect().await;
    assert_collection_member_links_atomic(&store)
        .await
        .expect("集合批次關聯：一筆無效整批不寫入");
}

#[tokio::test]
async fn postgres_connector_run_state_partial_update_does_not_clobber_patch() {
    let (store, _dsn, _db) = connect().await;
    assert_connector_run_state_partial_update(&store)
        .await
        .expect("update_connector_run_state 不得蓋掉 enabled/schedule");
}

#[tokio::test]
async fn postgres_candidate_natural_key_dedups_rediscovery() {
    let (store, _dsn, _db) = connect().await;
    assert_candidate_natural_key(&store)
        .await
        .expect("candidate 自然鍵：重跑不新增、被拒不復活、只附加證據");
}

#[tokio::test]
async fn postgres_jobs_purge_only_deletes_matching_terminal_rows() {
    let (store, _dsn, _db) = connect().await;
    assert_jobs_purge(&store)
        .await
        .expect("purge_jobs：只刪 collect+failed+夠舊，limit／非終態／count 對得上");
}

#[tokio::test]
async fn postgres_reclaim_orphan_collect_runs_marks_failed_and_idle() {
    let (store, _dsn, _db) = connect().await;
    // reclaim 收回全表 running collect job；與 collector shutdown 測試跨行程互斥。
    let _collect_lock = store
        .acquire_collect_state_test_lock()
        .await
        .expect("collect 狀態測試鎖");
    assert_reclaim_orphan_collect_runs(&store)
        .await
        .expect("reclaim：running collect job → failed（completed_at／固定 error）、running connector → idle（error_count 不動）");
}

#[tokio::test]
async fn postgres_candidate_discovery_concurrent_writers_do_not_duplicate_evidence() {
    let (store, _dsn, _db) = connect().await;
    assert_candidate_discovery_concurrent(&store, 20)
        .await
        .expect("兩個寫入者同時記錄同一份候選證據：只能留下一列證據");
}

/// 兩個連線同時 claim 同一列：只能一個人拿到，不掃共用表。
#[tokio::test]
async fn postgres_outbox_parallel_claim_does_not_double_send() {
    use chrono::Utc;
    use serde_json::json;
    use storage_core::{EventOutboxStore, EventOutboxTestSupport, OutboxEvent};
    use uuid::Uuid;

    let (store, dsn, _db) = connect().await;
    let run = Uuid::now_v7();
    let mut event = OutboxEvent::pending(
        format!("osint.conformance.outbox.parallel.{run}"),
        run.to_string(),
        Some(run),
        json!({"kind": "parallel"}),
        "conformance",
    );
    let epoch = chrono::DateTime::<Utc>::UNIX_EPOCH;
    event.created_at = epoch;
    event.next_attempt_at = epoch;
    let id = event.id;
    let tracker = OutboxContractTracker::default();
    tracker.track_outbox(id);
    let _guard = CleanupOutboxConformanceOnDrop::new(
        &dsn,
        tracker.outbox_ids.clone(),
        tracker.entity_ids.clone(),
    );
    store.enqueue_outbox(&event).await.expect("enqueue");

    let now = Utc::now();
    let lease = now + chrono::Duration::seconds(30);
    let left = store.clone();
    let right = store.clone();
    let (a, b) = tokio::join!(
        left.claim_outbox_by_id(id, now, lease),
        right.claim_outbox_by_id(id, now, lease),
    );
    let a = a.expect("claim a");
    let b = b.expect("claim b");
    let got = [a.is_some(), b.is_some()]
        .into_iter()
        .filter(|seen| *seen)
        .count();
    assert_eq!(
        got, 1,
        "兩個連線同時 claim 同一列，應恰好一人拿到，實際 {got}"
    );
    store.delete_outbox(id).await.expect("cleanup outbox");
}

/// 兩個連線同時把同一筆 pending candidate 核准：條件 UPDATE 只能讓一筆寫入 outbox。
#[tokio::test]
async fn postgres_concurrent_candidate_approve_writes_single_outbox_row() {
    use chrono::Utc;
    use core_model::{Candidate, CandidateStatus, CandidateType};
    use serde_json::json;
    use storage_core::{EventOutboxTestSupport, OutboxEvent, RelationalStore, TransactionalStore};
    use uuid::Uuid;

    let (store, dsn, _db) = connect().await;
    let now = Utc::now();
    let candidate = Candidate {
        id: Uuid::now_v7(),
        candidate_type: CandidateType::Account,
        value: format!("conformance-concurrent-approve-{}", Uuid::now_v7().simple()),
        normalized_value: "conformance-concurrent-approve".into(),
        collection_id: None,
        discovered_by: "conformance".into(),
        discovery_method: "account_expansion".into(),
        confidence: 0.8,
        score: 0.8,
        status: CandidateStatus::Pending,
        depth: 0,
        created_at: now,
        reviewed_at: None,
    };
    let candidate_id = candidate.id;
    let tracker = OutboxContractTracker::default();
    let guard = CleanupOutboxConformanceOnDrop::new(
        &dsn,
        tracker.outbox_ids.clone(),
        tracker.entity_ids.clone(),
    );
    guard.track_candidate(candidate_id);
    store
        .put_candidate(&candidate)
        .await
        .expect("put candidate");

    let approve = |handle: PostgresCanonicalStore| async move {
        let tx = handle.begin().await?;
        let changed = tx
            .store()
            .update_candidate_status(candidate_id, CandidateStatus::Approved, Utc::now())
            .await?;
        if changed {
            let event = OutboxEvent::pending(
                format!("osint.conformance.candidate.approve.{candidate_id}"),
                candidate_id.to_string(),
                Some(candidate_id),
                json!({"candidate_id": candidate_id}),
                "conformance",
            );
            tx.outbox().enqueue_outbox(&event).await?;
        }
        tx.commit().await?;
        Ok::<_, storage_core::StorageError>(changed)
    };

    let (left, right) = tokio::join!(approve(store.clone()), approve(store.clone()));
    let left = left.expect("left approve");
    let right = right.expect("right approve");
    assert_ne!(left, right, "兩個連線應恰好一個真的改到狀態");

    let rows = store
        .list_outbox_by_correlation_id(candidate_id)
        .await
        .expect("list outbox");
    for row in &rows {
        guard.track_outbox(row.id);
    }
    assert_eq!(
        rows.len(),
        1,
        "同時核准只能寫一列 outbox，實際 {}：{:?}",
        rows.len(),
        rows.iter().map(|r| r.id).collect::<Vec<_>>()
    );
    for row in &rows {
        store.delete_outbox(row.id).await.expect("cleanup outbox");
    }
    sqlx::query("DELETE FROM candidates WHERE id = $1")
        .bind(candidate_id)
        .execute(store.pool())
        .await
        .expect("cleanup candidate");
    drop(guard);
}

#[tokio::test]
async fn postgres_reclaim_orphan_jobs_only_touches_given_running_types() {
    // 一次性 DB：全表 UPDATE 不會碰到開發 DB 或其他測試。
    let (store, _dsn, _db) = connect().await;
    assert_reclaim_orphan_jobs(&store)
        .await
        .expect("reclaim_orphan_jobs：指定類型的 running → failed，其他不動");
}

#[tokio::test]
async fn postgres_chunk_store_contract() {
    let (store, _dsn, _db) = connect().await;
    storage_core::conformance::assert_chunk_store(&store)
        .await
        .expect("chunk store：整批取代／重切縮短／冪等／輸入檢查／FK CASCADE");
}

#[tokio::test]
async fn postgres_chunk_entity_store_contract() {
    // 一次性 DB：cooccurrence_stats 是全表計數，比前後差值不受其他測試干擾。
    let (store, _dsn, _db) = connect().await;
    storage_core::conformance::assert_chunk_entity_store(&store)
        .await
        .expect("chunk entity store：diff-replace 計數／冪等／clear／輸入檢查／分頁／對帳／CASCADE 不減計數");
}

/// ADR-016 D9 M4-2：交易內寫對應＋outbox，drop 不 commit 兩者都不存在、commit 兩者都存在。
#[tokio::test]
async fn postgres_chunk_entity_mapping_and_outbox_share_transaction() {
    let (store, _dsn, _db) = connect().await;
    storage_core::conformance::assert_chunk_entity_transactional(&store, "postgres")
        .await
        .expect("交易內對應＋outbox：drop 回滾兩者／commit 兩者都在／明確 rollback");
}

/// 同下面的並發測試，但每次寫入走 `begin → tx.chunk_entities() → tx.outbox() → commit`
/// （cooccurrence-worker 的實際路徑）。
#[tokio::test]
async fn postgres_chunk_entity_concurrent_writers_in_tx_keep_counts_exact() {
    let (store, _dsn, _db) = connect().await;
    for round in 0..5 {
        storage_core::conformance::assert_chunk_entity_concurrent_in_tx(&store, 4)
            .await
            .unwrap_or_else(|err| panic!("第 {round} 輪交易版並發共現寫入：{err}"));
    }
}

/// 多個 task 同時對不同文件寫同一對、同時清同一對、同時重送同一份文件：計數必須正確且冪等。
/// writers=4：TestDatabase 的池子是 5 條，留一條給斷言用的查詢，不讓測試卡在連線池等待。
#[tokio::test]
async fn postgres_chunk_entity_concurrent_writers_keep_counts_exact() {
    let (store, _dsn, _db) = connect().await;
    for round in 0..5 {
        storage_core::conformance::assert_chunk_entity_concurrent(&store, 4)
            .await
            .unwrap_or_else(|err| panic!("第 {round} 輪並發共現寫入：{err}"));
    }
}

/// ADR-018 M-b：參考名單匯入／Unchanged／新版本切換／回滾／回退／繁簡同 key。
#[tokio::test]
async fn postgres_reference_list_store_contract() {
    let (store, _dsn, _db) = connect().await;
    storage_core::conformance::assert_reference_list_store(&store)
        .await
        .expect(
            "reference list store：匯入／Unchanged／新版本／中途失敗回滾／切回舊版／繁簡同 key",
        );
}

/// 同一 list 同時最多一個 active：partial unique index 是最後防線，繞過 adapter 的寫入也要被擋。
#[tokio::test]
async fn postgres_reference_list_one_active_index_rejects_second_active() {
    let (store, dsn, _db) = connect().await;
    storage_core::conformance::assert_reference_list_store(&store)
        .await
        .expect("先建出有兩個版本的名單");
    let pool = sqlx::PgPool::connect(&dsn).await.expect("連一次性 DB");
    let err = sqlx::query(
        "UPDATE reference_list_versions SET active = TRUE \
         WHERE list_id = (SELECT list_id FROM reference_list_versions LIMIT 1)",
    )
    .execute(&pool)
    .await
    .expect_err("兩個 active 應被 reference_list_versions_one_active 擋下");
    assert!(
        err.to_string()
            .contains("reference_list_versions_one_active"),
        "{err}"
    );
    pool.close().await;
}
