//! KNOWN_GAPS §32：「處理失敗不 commit、靠 broker 重送」在同一個行程裡不成立，
//! 以及修法 (a)「原地退避重試」的真 Redpanda 驗證。
//!
//! * [`recv_without_seek_skips_failed_event`]：**回歸說明**，固定原始現象——直接 `recv`、
//!   失敗不 commit、接著讀下一則，下一則的 commit 會把 offset 推過失敗那則。
//!   這是「不要這樣寫」的證據，不是推薦做法。
//! * [`transient_failure_is_retried_in_place`]：第 2 則前兩次暫時性失敗、第三次成功 →
//!   處理順序 `[1, 2, 2, 2, 3]`，committed offset 涵蓋 3 則，重啟後沒有東西可讀。
//! * [`permanent_failure_is_recorded_and_committed`]：第 2 則永久性失敗 → 寫 failed 紀錄
//!   ＋ commit，繼續處理第 3 則，重啟後沒有東西可讀。
//! * [`stop_during_retry_leaves_event_uncommitted`]：重試中收到停止訊號 → 不 commit，
//!   重啟後**真的**重送第 2 則。

use std::sync::Mutex;
use std::time::Duration;

use core_events::{
    ErrorClass, EventConsumer, EventTopic, RetryBackoff, RetryOutcome, RetryReport, TestTopics,
    failed_event_for, retry_in_place,
};
use core_model::FailedEvent;
use core_observability::MetricsRegistry;
use serde_json::json;
use storage_core::conformance::{load_workspace_dotenv, required_env};
use tokio::sync::watch;

fn brokers() -> String {
    load_workspace_dotenv();
    let brokers = required_env("REDPANDA_BROKERS")
        .or_else(|_| required_env("OSINT__BROKER__BROKERS"))
        .unwrap_or_else(|_| "127.0.0.1:9092".into());
    assert!(brokers.contains("127.0.0.1") || brokers.contains("localhost"));
    brokers
}

const TOPIC: EventTopic = EventTopic::JobDispatched;

/// 同一個 key → 同一個 partition，順序固定。
async fn publish_three(topics: &TestTopics) {
    let producer = topics.producer("offset-probe").expect("producer");
    for n in 1..=3 {
        producer
            .publish(TOPIC, Some("same-key"), None, json!({"n": n}))
            .await
            .expect("publish");
    }
}

/// 模擬重啟：同一個 group 開新 consumer，看還讀不讀得到東西。
async fn read_after_restart(topics: &TestTopics, group: &str) -> Option<i64> {
    let consumer = topics
        .consumer(group, &[TOPIC.as_str()])
        .expect("restart consumer");
    let after = consumer.next_envelope(Duration::from_secs(8)).await;
    after.ok().and_then(|e| e.payload["n"].as_i64())
}

#[derive(Debug)]
enum ProbeErr {
    Transient,
    Permanent,
}

impl std::fmt::Display for ProbeErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

fn classify(err: &ProbeErr) -> ErrorClass {
    match err {
        ProbeErr::Transient => ErrorClass::Transient,
        ProbeErr::Permanent => ErrorClass::Permanent,
    }
}

fn fast_backoff() -> RetryBackoff {
    RetryBackoff::from_millis(10, 40).expect("backoff")
}

/// 照生產 worker 的寫法跑 3 則：`retry_in_place` 包處理、成功／永久性 commit、停止不 commit。
/// `fail` 決定第 n 則第 attempt 次（1 起算）要不要失敗。回處理順序與 failed 紀錄。
async fn run_worker(
    consumer: &EventConsumer,
    group: &str,
    stop: &watch::Receiver<bool>,
    fail: impl Fn(i64, u32) -> Option<ProbeErr>,
) -> (Vec<i64>, Vec<FailedEvent>, bool) {
    let metrics = MetricsRegistry::new();
    let seen = Mutex::new(Vec::new());
    let mut failed = Vec::new();
    let mut stopped = false;
    for _ in 0..3 {
        let envelope = consumer
            .next_envelope(Duration::from_secs(20))
            .await
            .expect("讀事件");
        let n = envelope.payload["n"].as_i64().unwrap();
        let attempt = std::sync::atomic::AtomicU32::new(0);
        let report = RetryReport {
            metrics: &metrics,
            retries_metric: "probe_retries_total",
            retrying_metric: "probe_retrying",
            subject: "probe",
        };
        let outcome = retry_in_place(
            stop,
            fast_backoff(),
            &report,
            || async {
                seen.lock().unwrap().push(n);
                let a = attempt.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                match fail(n, a) {
                    Some(err) => Err(err),
                    None => Ok(()),
                }
            },
            classify,
        )
        .await;
        match outcome {
            RetryOutcome::Done { .. } => {}
            RetryOutcome::Permanent { error, attempts } => {
                // 記錄器 stub：生產程式寫進 PostgreSQL failed_events。
                let row = failed_event_for(consumer, group, &envelope, error.to_string(), attempts)
                    .expect("剛讀到的事件一定有座標");
                failed.push(row);
            }
            RetryOutcome::Stopped { .. } => {
                stopped = true;
                break;
            }
        }
        consumer.commit_last().expect("commit");
    }
    let seen = seen.into_inner().unwrap();
    (seen, failed, stopped)
}

#[tokio::test]
async fn recv_without_seek_skips_failed_event() {
    let brokers = brokers();
    let topics = TestTopics::create(&brokers);
    publish_three(&topics).await;

    let first_pass: Vec<i64> = {
        let consumer = topics
            .consumer("legacy", &[TOPIC.as_str()])
            .expect("consumer");
        let mut seen = Vec::new();
        for _ in 0..3 {
            let env = consumer
                .next_envelope(Duration::from_secs(20))
                .await
                .expect("讀第一輪");
            let n = env.payload["n"].as_i64().unwrap();
            seen.push(n);
            if n != 2 {
                consumer.commit_last().expect("commit");
            }
            // n == 2：舊寫法「處理失敗，不 commit、讓 broker 重送」
        }
        seen
    };
    assert_eq!(
        first_pass,
        vec![1, 2, 3],
        "舊寫法：同一行程內第 2 則失敗後，下一次讀到的是第 3 則（沒有重讀）"
    );
    assert_eq!(
        read_after_restart(&topics, "legacy").await,
        None,
        "舊寫法：第 3 則 commit 後 offset 已越過第 2 則；重啟也不會重送——這就是 §32 的漏洞"
    );
}

#[tokio::test]
async fn transient_failure_is_retried_in_place() {
    let brokers = brokers();
    let topics = TestTopics::create(&brokers);
    publish_three(&topics).await;
    let group = topics.group("transient");
    let (_tx, stop) = watch::channel(false);

    let consumer = topics
        .consumer("transient", &[TOPIC.as_str()])
        .expect("consumer");
    let (seen, failed, stopped) = run_worker(&consumer, &group, &stop, |n, attempt| {
        (n == 2 && attempt <= 2).then_some(ProbeErr::Transient)
    })
    .await;
    assert!(!stopped);
    assert_eq!(
        seen,
        vec![1, 2, 2, 2, 3],
        "第 2 則暫時性失敗兩次後原地重試成功，沒有先讀第 3 則"
    );
    assert!(failed.is_empty(), "暫時性錯誤不寫 failed_events");
    drop(consumer);
    assert_eq!(
        read_after_restart(&topics, "transient").await,
        None,
        "committed offset 已涵蓋 3 則，重啟後沒有東西要重送"
    );
}

#[tokio::test]
async fn permanent_failure_is_recorded_and_committed() {
    let brokers = brokers();
    let topics = TestTopics::create(&brokers);
    publish_three(&topics).await;
    let group = topics.group("permanent");
    let (_tx, stop) = watch::channel(false);

    let consumer = topics
        .consumer("permanent", &[TOPIC.as_str()])
        .expect("consumer");
    let (seen, failed, stopped) = run_worker(&consumer, &group, &stop, |n, _| {
        (n == 2).then_some(ProbeErr::Permanent)
    })
    .await;
    assert!(!stopped);
    assert_eq!(seen, vec![1, 2, 3], "永久性錯誤只試一次，接著處理第 3 則");
    assert_eq!(failed.len(), 1, "第 2 則寫進 failed 紀錄");
    let row = &failed[0];
    assert_eq!(
        row.topic,
        TOPIC.as_str(),
        "failed_events.topic 是邏輯名稱，不含 namespace"
    );
    assert_eq!(row.consumer_group, group);
    assert_eq!(row.attempt_count, 1);
    assert_eq!(row.envelope["payload"]["n"], 2);
    drop(consumer);
    assert_eq!(
        read_after_restart(&topics, "permanent").await,
        None,
        "永久性失敗寫完紀錄後已 commit，重啟後不重送（重放走 /ops/dlq）"
    );
}

#[tokio::test]
async fn stop_during_retry_leaves_event_uncommitted() {
    let brokers = brokers();
    let topics = TestTopics::create(&brokers);
    publish_three(&topics).await;
    let group = topics.group("stop");
    let (tx, stop) = watch::channel(false);

    let consumer = topics
        .consumer("stop", &[TOPIC.as_str()])
        .expect("consumer");
    let (seen, failed, stopped) = run_worker(&consumer, &group, &stop, |n, _| {
        if n == 2 {
            // 第一次失敗時就送停止訊號：退避被打斷。
            let _ = tx.send(true);
            Some(ProbeErr::Transient)
        } else {
            None
        }
    })
    .await;
    assert!(stopped, "退避中收到停止訊號要回 Stopped");
    assert_eq!(seen, vec![1, 2]);
    assert!(failed.is_empty());
    drop(consumer);
    assert_eq!(
        read_after_restart(&topics, "stop").await,
        Some(2),
        "停止時沒有 commit 第 2 則，offset 停在它之前，重啟後真的重送"
    );
}
