use storage_core::ProjectionStore;
use storage_core::conformance::{
    assert_cooccurrence_sweep_and_counts, assert_graph_cooccurrence_excluded,
    assert_graph_store_contract, assert_projection_store_contract, load_workspace_dotenv,
    required_env,
};
use storage_neo4j::Neo4jStore;
use uuid::Uuid;

#[tokio::test]
async fn neo4j_graph_and_projection_conformance() {
    load_workspace_dotenv();
    let uri = required_env("NEO4J_URI").expect("NEO4J_URI");
    let user = required_env("NEO4J_USER").expect("NEO4J_USER");
    let password = required_env("NEO4J_PASSWORD").expect("NEO4J_PASSWORD");
    assert!(
        uri.contains("127.0.0.1") || uri.contains("localhost"),
        "conformance 只連本機 Neo4j，實際 URI host 不像本機：{}",
        storage_core::StorageError::sanitize(&uri)
    );

    let store = Neo4jStore::connect(&uri, &user, &password, 5)
        .await
        .expect("連 Neo4j");

    let graph = assert_graph_store_contract(&store).await;
    // 共現邊讀取端排除（ADR-016 D9 M4-1）。放在 graph 契約之後：那支會 wipe，
    // 這支用自己的節點，跑完自己清。
    // Neo4jStore 是 Clone（內含連線池 handle），async move 才不用借 rid。
    let cooccurrence = assert_graph_cooccurrence_excluded(&store, |rid| {
        let store = store.clone();
        async move { store.stored_edge(&rid).await }
    })
    .await;

    // M4-4：共現 sweep 與計數。會 wipe 整張圖（同 graph 契約）。
    let sweep = assert_cooccurrence_sweep_and_counts(&store).await;

    let projection = format!("osint-conformance-graph-{}", Uuid::now_v7());
    let proj = assert_projection_store_contract(&store, &projection).await;
    let _ = store.reset_projection(&projection).await;

    graph.expect("GraphStore 契約");
    cooccurrence.expect("共現邊讀取端排除契約");
    sweep.expect("共現 sweep／計數契約");
    proj.expect("ProjectionStore 契約");
}

/// `:ProjectionState` 的共現階段狀態 round-trip（M4-4）：寫入 `cooccurrence` 後讀回相同；
/// 不帶 `cooccurrence` 的寫入讀回 `None`（舊格式相容）。
#[tokio::test]
async fn neo4j_rebuild_status_round_trips_cooccurrence_stage() {
    use storage_core::{CooccurrenceRebuildStatus, RebuildState, RebuildStatus, SweepState};
    load_workspace_dotenv();
    let uri = required_env("NEO4J_URI").expect("NEO4J_URI");
    let user = required_env("NEO4J_USER").expect("NEO4J_USER");
    let password = required_env("NEO4J_PASSWORD").expect("NEO4J_PASSWORD");
    assert!(uri.contains("127.0.0.1") || uri.contains("localhost"));
    let store = Neo4jStore::connect(&uri, &user, &password, 2)
        .await
        .expect("連 Neo4j");
    let projection = format!("osint-conformance-cooc-status-{}", Uuid::now_v7());
    let mut status = RebuildStatus::idle(&projection);
    status.state = RebuildState::Completed;
    status.cooccurrence = Some(CooccurrenceRebuildStatus {
        epoch: Some(Uuid::now_v7()),
        scanned: 10,
        applied: 7,
        deleted: 1,
        skipped_merged: 1,
        skipped_missing: 1,
        failed: 0,
        swept: 3,
        sweep: SweepState::Completed,
    });
    store.set_rebuild_status(&status).await.unwrap();
    let got = store.rebuild_status(&projection).await.unwrap();
    let mut without = status.clone();
    without.cooccurrence = None;
    store.set_rebuild_status(&without).await.unwrap();
    let got_without = store.rebuild_status(&projection).await.unwrap();
    let _ = store.reset_projection(&projection).await;
    assert_eq!(got, status);
    assert_eq!(got_without.cooccurrence, None);
}
