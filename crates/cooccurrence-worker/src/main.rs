//! `osint-cooccurrence-worker`：訂閱 entity.extracted 與 document.chunked，兩個輸入都齊時
//! 算段落↔實體對應與共現配對（ADR-016 D9 M3）。
//!
//! ```text
//! osint-cooccurrence-worker              常駐消費 entity.extracted、document.chunked
//! osint-cooccurrence-worker --rebuild    從 PostgreSQL 重算全部有段落的文件後結束
//! ```
//!
//! 兩種模式都走同一條寫入路徑：對應與 `cooccurrence.changed` outbox 同一交易（ADR-016 D9-8）。
//! outbox 由 `osint-api` 的郵差送出，這個 binary 不需要 producer。
//!
//! **不訂 `entity.merged`**：整個 codebase 沒有任何 producer（只有 topics.rs 定義），訂了只會
//! 靜默永遠收不到。merge 後的過時對應由 `--rebuild` 與 `/ops/cooccurrence` 的
//! `merged_entity_refs` 對帳處理。
//!
//! 沒有用 clap：只有一個旗標，理由同 osint-chunk-worker。

use std::time::Duration;

use cooccurrence::MapperConfig;
use cooccurrence_worker::{CooccurrenceWorker, serve_health};
use core_config::AppConfig;
use core_events::{EventConsumer, EventTopic};
use core_model::FailedEvent;
use core_observability::{MetricsRegistry, init_tracing};
use storage_core::RelationalStore;
use storage_core::conformance::load_workspace_dotenv;
use storage_postgres::PostgresCanonicalStore;

/// 每處理幾則事件量一次 consumer lag（同 chunk-worker）。
const LAG_PROBE_EVERY: u64 = 10;
const LAG_TIMEOUT: Duration = Duration::from_secs(2);

const USAGE: &str = "用法：
  osint-cooccurrence-worker            常駐消費 entity.extracted、document.chunked
  osint-cooccurrence-worker --rebuild  從 PostgreSQL 重算全部有段落的文件後結束（有變動的配對照常寫 cooccurrence.changed outbox）";

#[derive(Debug, PartialEq, Eq)]
enum ParsedArgs {
    Run { rebuild: bool },
    Help,
}

fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<ParsedArgs, String> {
    let mut rebuild = false;
    for arg in args {
        match arg.as_str() {
            "--rebuild" => rebuild = true,
            "-h" | "--help" => return Ok(ParsedArgs::Help),
            other => return Err(format!("不認得的參數 `{other}`。\n{USAGE}")),
        }
    }
    Ok(ParsedArgs::Run { rebuild })
}

fn update_queue_depth(consumer: &EventConsumer, metrics: &MetricsRegistry) {
    match consumer.consumer_lag(LAG_TIMEOUT) {
        Ok(lag) => metrics.set_queue_depth(lag),
        Err(err) => {
            tracing::warn!(error = %err, "量不到 consumer lag，osint_queue_depth 這輪不更新")
        }
    }
}

#[tokio::main]
async fn main() {
    load_workspace_dotenv();
    if let Err(err) = init_tracing("info,rdkafka=warn,librdkafka=warn") {
        eprintln!("tracing 已初始化：{err}");
    }
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(ParsedArgs::Help) => {
            println!("{USAGE}");
            return;
        }
        Ok(ParsedArgs::Run { rebuild }) => rebuild,
        Err(err) => {
            eprintln!("{err}");
            std::process::exit(2);
        }
    };
    if let Err(err) = run(args).await {
        tracing::error!(error = %err, "osint-cooccurrence-worker 結束");
        eprintln!("{err}");
        std::process::exit(1);
    }
}

async fn run(rebuild: bool) -> Result<(), String> {
    let cfg = AppConfig::load().map_err(|err| err.to_string())?;
    let section = cfg.cooccurrence_worker.clone();
    let mapper = MapperConfig {
        max_entities_per_chunk: section.max_entities_per_chunk,
    };

    let dsn = cfg
        .storage
        .canonical
        .dsn_secret_ref
        .resolve()
        .map_err(|err| err.to_string())?;
    let store = PostgresCanonicalStore::connect(&dsn, cfg.storage.canonical.pool_max)
        .await
        .map_err(|err| err.to_string())?;
    store.migrate().await.map_err(|err| err.to_string())?;
    let metrics = MetricsRegistry::new();
    let service = CooccurrenceWorker::new(store.clone(), mapper, metrics.clone())?;

    if rebuild {
        let mut stop = core_observability::shutdown_watch();
        let started = std::time::Instant::now();
        let report = service
            .rebuild(section.rebuild_page_size, &mut stop)
            .await
            .map_err(|err| err.to_string())?;
        tracing::info!(
            ?report,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "rebuild 結束"
        );
        println!(
            "rebuild {}：掃過 {} 份，處理 {} 份，等待（輸入未齊）{} 份，失敗 {} 份，\
             新增配對 {}，刪除配對 {}，寫入 cooccurrence.changed {} 則，耗時 {:.1}s",
            if report.interrupted {
                "被中斷"
            } else {
                "完成"
            },
            report.scanned,
            report.mapped,
            report.waiting,
            report.failed,
            report.pairs_added,
            report.pairs_removed,
            report.events_enqueued,
            started.elapsed().as_secs_f64()
        );
        if report.failed > 0 {
            return Err(format!(
                "{} 份文件對應失敗，見上方 error log",
                report.failed
            ));
        }
        return Ok(());
    }

    let bind = section.bind.clone();
    let health_store = store.clone();
    let health_metrics = metrics.clone();
    tokio::spawn(async move {
        if let Err(err) = serve_health(&bind, health_metrics, health_store).await {
            tracing::error!(error = %err, "cooccurrence-worker health 結束");
        }
    });

    let consumer = EventConsumer::connect(
        &cfg.broker.brokers,
        &section.consumer_group,
        &[
            EventTopic::EntityExtracted.as_str(),
            EventTopic::DocumentChunked.as_str(),
        ],
    )
    .map_err(|err| err.to_string())?;
    tracing::info!(
        group = %section.consumer_group,
        max_entities_per_chunk = section.max_entities_per_chunk,
        "cooccurrence-worker 開始消費 entity.extracted、document.chunked"
    );

    // 循序處理（同 chunk-worker）：要更高吞吐是加 partition 與實例，不是對外部輸入無界 spawn
    // （CLAUDE.md §6）。兩個 topic 的 key 都是 document_id，同一份文件落在同一個 partition 序號，
    // 但跨 topic 不保證同一個 consumer；同一份文件被兩個實例同時處理時由 storage 的列鎖排隊。
    let mut processed = 0_u64;
    let mut stop = core_observability::shutdown_watch();
    loop {
        tokio::select! {
            _ = stop.changed() => {
                tracing::info!("收到停止訊號（SIGTERM／SIGINT），cooccurrence-worker 結束");
                break;
            }
            result = consumer.next_envelope(Duration::from_secs(30)) => {
                match result {
                    Ok(envelope) => {
                        match service.handle_payload(&envelope.payload).await {
                            Ok(outcome) => tracing::debug!(
                                document_id = %outcome.document_id(),
                                event_id = %envelope.id,
                                event_type = %envelope.event_type,
                                ?outcome,
                                "對應處理完畢"
                            ),
                            Err(err) => {
                                // 毒訊息不卡 partition：記 failed_event（ADR-008）後照常提交 offset。
                                // 對應沒寫入（交易回滾），重送或 --rebuild 會再試。
                                tracing::error!(error = %err, event_id = %envelope.id, "對應失敗，仍提交 offset");
                                if let Some((topic, partition, offset)) = consumer.last_coordinates() {
                                    let failed = FailedEvent {
                                        id: uuid::Uuid::now_v7(),
                                        topic,
                                        partition,
                                        offset,
                                        consumer_group: section.consumer_group.clone(),
                                        failure_reason: err.to_string(),
                                        attempt_count: 1,
                                        envelope: serde_json::to_value(&envelope)
                                            .unwrap_or(serde_json::json!({})),
                                        first_seen: chrono::Utc::now(),
                                        last_seen: chrono::Utc::now(),
                                        replayed_at: None,
                                    };
                                    if let Err(store_err) = store.put_failed_event(&failed).await {
                                        tracing::warn!(error = %store_err, "寫入 failed_events 失敗，事件仍會照常提交 offset");
                                    }
                                }
                            }
                        }
                        if let Err(err) = consumer.commit_last() {
                            tracing::warn!(error = %err, "commit offset 失敗");
                        }
                        processed += 1;
                        if processed.is_multiple_of(LAG_PROBE_EVERY) {
                            update_queue_depth(&consumer, &metrics);
                        }
                    }
                    Err(core_events::EventError::ConsumeTimeout { .. }) => {
                        update_queue_depth(&consumer, &metrics);
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "消費 entity.extracted／document.chunked 失敗");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Result<ParsedArgs, String> {
        parse_args(v.iter().map(|s| (*s).to_string()))
    }

    #[test]
    fn parses_flags() {
        assert_eq!(args(&[]).unwrap(), ParsedArgs::Run { rebuild: false });
        assert_eq!(
            args(&["--rebuild"]).unwrap(),
            ParsedArgs::Run { rebuild: true }
        );
        assert_eq!(args(&["--help"]).unwrap(), ParsedArgs::Help);
        let err = args(&["--drop"]).unwrap_err();
        assert!(err.contains("--drop") && err.contains("--rebuild"), "{err}");
    }
}
