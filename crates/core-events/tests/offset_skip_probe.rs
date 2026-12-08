//! 實測：「處理失敗不 commit、靠 broker 重送」在同一個行程裡是否成立。
//!
//! 送 3 則；第 1 則 commit、第 2 則**不** commit（模擬處理失敗）、第 3 則 commit。
//! 然後用同一個 group 開新 consumer（模擬重啟）看從哪一則開始讀。

use std::time::Duration;

use core_events::{EventTopic, TestTopics};
use serde_json::json;
use storage_core::conformance::{load_workspace_dotenv, required_env};

fn brokers() -> String {
    load_workspace_dotenv();
    let brokers = required_env("REDPANDA_BROKERS")
        .or_else(|_| required_env("OSINT__BROKER__BROKERS"))
        .unwrap_or_else(|_| "127.0.0.1:9092".into());
    assert!(brokers.contains("127.0.0.1") || brokers.contains("localhost"));
    brokers
}

#[tokio::test]
async fn uncommitted_failure_is_skipped_once_a_later_event_commits() {
    let brokers = brokers();
    let topics = TestTopics::create(&brokers);
    let topic = EventTopic::JobDispatched.as_str();

    let producer = topics.producer("offset-probe").expect("producer");
    for n in 1..=3 {
        producer
            .publish(
                EventTopic::JobDispatched,
                Some("same-key"),
                None,
                json!({"n": n}),
            )
            .await
            .expect("publish");
    }

    let first_pass: Vec<i64> = {
        let consumer = topics.consumer("probe", &[topic]).expect("consumer");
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
            // n == 2：模擬處理失敗，不 commit
        }
        seen
    };
    assert_eq!(
        first_pass,
        vec![1, 2, 3],
        "第一輪：同一行程內第 2 則失敗後，下一次讀到的是第 3 則（沒有重讀）"
    );

    // 模擬重啟：同一個 group 的新 consumer
    let consumer = topics.consumer("probe", &[topic]).expect("consumer 2");
    let after_restart = consumer.next_envelope(Duration::from_secs(8)).await;
    let redelivered = after_restart.ok().map(|e| e.payload["n"].as_i64().unwrap());
    eprintln!("重啟後讀到：{redelivered:?}（None = 沒有任何事件被重送）");
    assert_eq!(
        redelivered, None,
        "第 3 則 commit 後 offset 已越過第 2 則；重啟也不會重送第 2 則"
    );
}
