//! 原地退避重試同一則事件（KNOWN_GAPS §32 修法 (a)，owner 裁決 2026-12-08）。
//!
//! # 為什麼不能「不 commit、讓 broker 重送」
//!
//! [`EventConsumer::next_envelope`] 只是 `recv()`，不會 seek 回失敗的位置。處理失敗後
//! 不 commit、直接讀下一則，下一則成功時 [`EventConsumer::commit_last`] 就把 offset
//! 推過失敗那則——那則事件**靜默遺失**（`crates/core-events/tests/offset_skip_probe.rs`
//! 的 `recv_without_seek_skips_failed_event` 固定了這個現象）。只有「失敗後、下一則
//! commit 前行程就被殺」才真的會重送。
//!
//! # 這裡的做法
//!
//! 處理失敗時依錯誤分類決定：
//!
//! | 分類 | 行為 | 呼叫端接著做什麼 |
//! |---|---|---|
//! | [`ErrorClass::Transient`]／[`ErrorClass::TransientAfter`] | 指數退避後**原地重試同一則**，不放棄、不讀下一則 | 成功後照常 commit |
//! | [`ErrorClass::Permanent`] | 立刻回 [`RetryOutcome::Permanent`] | 寫 failed_events（ADR-008）後 commit |
//! | [`ErrorClass::Interrupted`] | 立刻回 [`RetryOutcome::Stopped`] | **不 commit**，結束行程 |
//!
//! 退避中收到停止訊號（SIGTERM／SIGINT）也回 [`RetryOutcome::Stopped`]。這時 offset 停在
//! 失敗那則之前（沒有任何後續 commit），下次啟動**真的會**重送。
//!
//! **不確定時歸暫時性**：寧可卡住讓人看到 lag，不要靜默丟。代價是永久性錯誤被誤判時
//! 會永遠卡在同一則——所以每次重試都更新 `*_retries_total`、`*_retrying`（目前連續重試
//! 次數），並在第 1 次與每 [`WARN_EVERY`] 次重試記一行帶事件座標的 warn
//! （runbook：`docs/operations/OPERATIONS.md`「worker 卡在重試」）。

use std::future::Future;
use std::time::Duration;

use core_model::FailedEvent;
use core_observability::MetricsRegistry;
use tokio::sync::watch;

use crate::envelope::EventEnvelope;
use crate::kafka::EventConsumer;

/// 第 1 次重試與之後每幾次重試記一行 warn；其餘記 debug，不洗版。
pub const WARN_EVERY: u32 = 10;

/// 一個錯誤該怎麼處理。各服務的錯誤型別提供 `classify()` 回這個。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// 環境暫時有問題（後端連不上、逾時、5xx、連線池逾時，或不確定的錯誤）。原地重試。
    Transient,
    /// 同 [`Self::Transient`]，但對方建議至少等這麼久（例如 HTTP `Retry-After`）。
    /// 實際等待取「退避值」與這個值的較大者。
    TransientAfter(Duration),
    /// 這則事件本身壞掉（payload 缺欄位、schema 不符、違反資料約束），重送也一樣壞。
    Permanent,
    /// 處理途中收到停止訊號。不 commit，下次啟動重送。
    Interrupted,
}

/// 指數退避參數：`initial`、`initial×2`、`initial×4`…，封頂 `max`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryBackoff {
    initial: Duration,
    max: Duration,
}

impl RetryBackoff {
    /// `initial` 與 `max` 都必須 > 0，且 `max ≥ initial`。
    pub fn new(initial: Duration, max: Duration) -> Result<Self, String> {
        if initial.is_zero() {
            return Err("退避初始值必須 > 0（0 會變成無間隔的忙迴圈打爆後端）".into());
        }
        if max.is_zero() {
            return Err("退避上限必須 > 0".into());
        }
        if max < initial {
            return Err(format!(
                "退避上限（{} ms）必須 ≥ 初始值（{} ms）",
                max.as_millis(),
                initial.as_millis()
            ));
        }
        Ok(Self { initial, max })
    }

    /// 從 config 的 `backoff_initial_ms`／`backoff_max_ms` 建立。驗證規則同 [`Self::new`]。
    pub fn from_millis(initial_ms: u64, max_ms: u64) -> Result<Self, String> {
        Self::new(
            Duration::from_millis(initial_ms),
            Duration::from_millis(max_ms),
        )
    }

    #[must_use]
    pub fn initial(&self) -> Duration {
        self.initial
    }

    #[must_use]
    pub fn max(&self) -> Duration {
        self.max
    }

    /// 第 `retry` 次重試（1 起算）之前要等多久。`retry = 0` 視同 1。
    #[must_use]
    pub fn delay_for(&self, retry: u32) -> Duration {
        let shift = retry.saturating_sub(1);
        let factor = 1_u32.checked_shl(shift).unwrap_or(u32::MAX);
        self.initial
            .checked_mul(factor)
            .unwrap_or(self.max)
            .min(self.max)
    }
}

impl Default for RetryBackoff {
    /// 1 s 起、×2、封頂 30 s（與 `[chunk_embedder]` 預設相同）。
    fn default() -> Self {
        Self {
            initial: Duration::from_secs(1),
            max: Duration::from_secs(30),
        }
    }
}

/// 重試時要更新哪些指標、log 裡怎麼稱呼這則事件。
pub struct RetryReport<'a> {
    pub metrics: &'a MetricsRegistry,
    /// 每次重試 +1 的 counter，例如 `osint_graph_worker_retries_total`。
    pub retries_metric: &'static str,
    /// 目前連續重試次數的 gauge（0 ＝ 沒有在重試），例如 `osint_graph_worker_retrying`。
    pub retrying_metric: &'static str,
    /// log 用的事件座標，見 [`event_subject`]。
    pub subject: &'a str,
}

/// [`retry_in_place`] 的結果。
#[derive(Debug)]
pub enum RetryOutcome<T, E> {
    /// 成功。`retries` 是成功之前重試了幾次（0 ＝ 第一次就成功）。
    Done { value: T, retries: u32 },
    /// 永久性錯誤。`attempts` 是總共試了幾次（含第一次），給 `failed_events.attempt_count`。
    Permanent { error: E, attempts: u32 },
    /// 收到停止訊號（退避中，或錯誤被分類為 [`ErrorClass::Interrupted`]）。**不要 commit**。
    Stopped { retries: u32 },
}

/// 對同一則事件反覆呼叫 `op`，直到成功、永久性錯誤或收到停止訊號。
///
/// * `op` 每次都要重做整則事件的處理（呼叫端要確保處理冪等——CLAUDE.md §5）。
/// * 進行中的 `op` **不會**被停止訊號打斷；只有退避等待會。要在處理中途停，讓 `op`
///   自己看 `stop` 並回一個分類為 [`ErrorClass::Interrupted`] 的錯誤。
/// * 返回前一定把 `retrying_metric` 設回 0。
pub async fn retry_in_place<T, E, F, Fut, C>(
    stop: &watch::Receiver<bool>,
    backoff: RetryBackoff,
    report: &RetryReport<'_>,
    mut op: F,
    classify: C,
) -> RetryOutcome<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    C: Fn(&E) -> ErrorClass,
    E: std::fmt::Display,
{
    let mut retries: u32 = 0;
    let outcome = loop {
        let err = match op().await {
            Ok(value) => break RetryOutcome::Done { value, retries },
            Err(err) => err,
        };
        let hint = match classify(&err) {
            ErrorClass::Permanent => {
                break RetryOutcome::Permanent {
                    error: err,
                    attempts: retries.saturating_add(1),
                };
            }
            ErrorClass::Interrupted => break RetryOutcome::Stopped { retries },
            ErrorClass::Transient => None,
            ErrorClass::TransientAfter(after) => Some(after),
        };
        retries = retries.saturating_add(1);
        let wait = hint.map_or(backoff.delay_for(retries), |after| {
            after.max(backoff.delay_for(retries))
        });
        report.metrics.inc(report.retries_metric, 1);
        report
            .metrics
            .set_gauge(report.retrying_metric, u64::from(retries));
        if retries == 1 || retries.is_multiple_of(WARN_EVERY) {
            tracing::warn!(
                subject = report.subject,
                retries,
                wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                error = %err,
                "暫時性錯誤，退避後原地重試同一則（不讀下一則、不 commit）。\
                 若同一則一直重試、錯誤訊息看起來是資料本身的問題，可能是永久性錯誤被誤判，\
                 見 OPERATIONS.md「worker 卡在重試」"
            );
        } else {
            tracing::debug!(subject = report.subject, retries, error = %err, "原地重試中");
        }
        if sleep_or_stop(stop, wait).await {
            tracing::info!(
                subject = report.subject,
                retries,
                "退避中收到停止訊號，這則不 commit，下次啟動重送"
            );
            break RetryOutcome::Stopped { retries };
        }
    };
    report.metrics.set_gauge(report.retrying_metric, 0);
    if let RetryOutcome::Done { retries, .. } = &outcome
        && *retries > 0
    {
        tracing::info!(
            subject = report.subject,
            retries = *retries,
            "原地重試後成功"
        );
    }
    outcome
}

/// 睡 `wait`；期間收到停止訊號就提早回 `true`。
///
/// 先看當下值：訊號可能早就送出、而且已經被呼叫端的 receiver 看過（`changed()` 不會再觸發）。
/// sender 被丟掉（`changed()` 回 Err）代表不會再有停止訊號，照常睡完。
async fn sleep_or_stop(stop: &watch::Receiver<bool>, wait: Duration) -> bool {
    if *stop.borrow() {
        return true;
    }
    let mut rx = stop.clone();
    let stopped = async move {
        loop {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
            if *rx.borrow() {
                return;
            }
        }
    };
    tokio::select! {
        () = tokio::time::sleep(wait) => *stop.borrow(),
        () = stopped => true,
    }
}

/// log 用的事件座標：`<topic>[<partition>]@<offset> event_id=<id>`。
#[must_use]
pub fn event_subject(consumer: &EventConsumer, envelope: &EventEnvelope) -> String {
    match consumer.last_coordinates() {
        Some((topic, partition, offset)) => {
            format!("{topic}[{partition}]@{offset} event_id={}", envelope.id)
        }
        None => format!("{} event_id={}", envelope.event_type, envelope.id),
    }
}

/// 組一列 failed_events（ADR-008）。取不到 offset 座標時回 `None`（呼叫端要 warn）。
///
/// `consumer` 必須剛讀到 `envelope`——座標取自 [`EventConsumer::last_coordinates`]。
#[must_use]
pub fn failed_event_for(
    consumer: &EventConsumer,
    consumer_group: &str,
    envelope: &EventEnvelope,
    reason: String,
    attempts: u32,
) -> Option<FailedEvent> {
    let (topic, partition, offset) = consumer.last_coordinates()?;
    let now = chrono::Utc::now();
    Some(FailedEvent {
        id: uuid::Uuid::now_v7(),
        topic,
        partition,
        offset,
        consumer_group: consumer_group.to_string(),
        failure_reason: reason,
        attempt_count: i32::try_from(attempts.max(1)).unwrap_or(i32::MAX),
        envelope: serde_json::to_value(envelope).unwrap_or(serde_json::json!({})),
        first_seen: now,
        last_seen: now,
        replayed_at: None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;

    #[derive(Debug)]
    enum TestErr {
        Transient,
        TransientAfter(Duration),
        Permanent,
        Interrupted,
    }

    impl std::fmt::Display for TestErr {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{self:?}")
        }
    }

    fn classify(err: &TestErr) -> ErrorClass {
        match err {
            TestErr::Transient => ErrorClass::Transient,
            TestErr::TransientAfter(d) => ErrorClass::TransientAfter(*d),
            TestErr::Permanent => ErrorClass::Permanent,
            TestErr::Interrupted => ErrorClass::Interrupted,
        }
    }

    const RETRIES: &str = "test_retries_total";
    const RETRYING: &str = "test_retrying";

    fn report<'a>(metrics: &'a MetricsRegistry) -> RetryReport<'a> {
        RetryReport {
            metrics,
            retries_metric: RETRIES,
            retrying_metric: RETRYING,
            subject: "test[0]@1",
        }
    }

    fn metric(metrics: &MetricsRegistry, name: &str) -> Option<u64> {
        metrics
            .render_prometheus()
            .lines()
            .find(|l| l.starts_with(&format!("{name} ")))
            .and_then(|l| l.rsplit(' ').next()?.parse().ok())
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let b = RetryBackoff::from_millis(1_000, 30_000).unwrap();
        let got: Vec<u64> = (1..=8).map(|n| b.delay_for(n).as_millis() as u64).collect();
        assert_eq!(
            got,
            vec![1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000]
        );
        // 很大的次數不能溢位。
        assert_eq!(b.delay_for(u32::MAX), Duration::from_secs(30));
        assert_eq!(b.delay_for(0), Duration::from_secs(1));
    }

    #[test]
    fn backoff_rejects_zero_and_inverted() {
        assert!(RetryBackoff::from_millis(0, 1_000).is_err());
        assert!(RetryBackoff::from_millis(1_000, 0).is_err());
        assert!(RetryBackoff::from_millis(2_000, 1_000).is_err());
        assert!(RetryBackoff::from_millis(1_000, 1_000).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn transient_n_times_then_success_calls_n_plus_one() {
        let metrics = MetricsRegistry::new();
        let (_tx, stop) = watch::channel(false);
        let calls = AtomicU32::new(0);
        let started = tokio::time::Instant::now();
        let out = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if n <= 3 {
                    Err(TestErr::Transient)
                } else {
                    Ok(n)
                }
            },
            classify,
        )
        .await;
        assert!(
            matches!(
                out,
                RetryOutcome::Done {
                    value: 4,
                    retries: 3
                }
            ),
            "{out:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        // 1 + 2 + 4 秒（虛擬時鐘）。
        assert_eq!(started.elapsed(), Duration::from_secs(7));
        assert_eq!(metric(&metrics, RETRIES), Some(3));
        assert_eq!(metric(&metrics, RETRYING), Some(0), "結束後 gauge 要歸零");
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_returns_after_one_call() {
        let metrics = MetricsRegistry::new();
        let (_tx, stop) = watch::channel(false);
        let calls = AtomicU32::new(0);
        let out: RetryOutcome<(), TestErr> = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(TestErr::Permanent)
            },
            classify,
        )
        .await;
        assert!(
            matches!(
                out,
                RetryOutcome::Permanent {
                    error: TestErr::Permanent,
                    attempts: 1
                }
            ),
            "{out:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(metric(&metrics, RETRIES), None, "沒有重試就不該有計數");
    }

    #[tokio::test(start_paused = true)]
    async fn transient_then_permanent_counts_attempts() {
        let metrics = MetricsRegistry::new();
        let (_tx, stop) = watch::channel(false);
        let calls = AtomicU32::new(0);
        let out: RetryOutcome<(), TestErr> = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async {
                if calls.fetch_add(1, Ordering::SeqCst) < 2 {
                    Err(TestErr::Transient)
                } else {
                    Err(TestErr::Permanent)
                }
            },
            classify,
        )
        .await;
        assert!(
            matches!(out, RetryOutcome::Permanent { attempts: 3, .. }),
            "{out:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stop_during_backoff_returns_stopped_immediately() {
        let metrics = MetricsRegistry::new();
        let (tx, stop) = watch::channel(false);
        let calls = AtomicU32::new(0);
        let started = tokio::time::Instant::now();
        let rep = report(&metrics);
        let fut = retry_in_place(
            &stop,
            RetryBackoff::from_millis(60_000, 60_000).unwrap(),
            &rep,
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(TestErr::Transient)
            },
            classify,
        );
        let stopper = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            tx.send(true).unwrap();
        };
        let (out, ()) = tokio::join!(fut, stopper);
        assert!(
            matches!(out, RetryOutcome::Stopped { retries: 1 }),
            "{out:?}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(5),
            "停止訊號要打斷 60 s 的退避，不是睡完"
        );
        assert_eq!(metric(&metrics, RETRYING), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn stop_already_signalled_and_seen_still_stops() {
        // 呼叫端的 receiver 已經看過 true（changed() 不會再觸發）——要靠 borrow() 判斷。
        let metrics = MetricsRegistry::new();
        let (tx, mut stop) = watch::channel(false);
        tx.send(true).unwrap();
        stop.changed().await.unwrap();
        let out: RetryOutcome<(), TestErr> = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async { Err(TestErr::Transient) },
            classify,
        )
        .await;
        assert!(
            matches!(out, RetryOutcome::Stopped { retries: 1 }),
            "{out:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_sender_does_not_spin_or_stop() {
        // sender 被丟掉時 changed() 立刻回 Err；不能把它當停止，也不能變成忙迴圈。
        let metrics = MetricsRegistry::new();
        let (tx, stop) = watch::channel(false);
        drop(tx);
        let calls = AtomicU32::new(0);
        let started = tokio::time::Instant::now();
        let out = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(TestErr::Transient)
                } else {
                    Ok(())
                }
            },
            classify,
        )
        .await;
        assert!(
            matches!(out, RetryOutcome::Done { retries: 1, .. }),
            "{out:?}"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn interrupted_class_returns_stopped_without_retry() {
        let metrics = MetricsRegistry::new();
        let (_tx, stop) = watch::channel(false);
        let out: RetryOutcome<(), TestErr> = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async { Err(TestErr::Interrupted) },
            classify,
        )
        .await;
        assert!(
            matches!(out, RetryOutcome::Stopped { retries: 0 }),
            "{out:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_is_capped_over_many_retries() {
        // 12 次暫時性失敗：1+2+4+8+16+30×7 = 241 s（虛擬時鐘），證明封頂 30 s。
        let metrics = MetricsRegistry::new();
        let (_tx, stop) = watch::channel(false);
        let calls = AtomicU32::new(0);
        let started = tokio::time::Instant::now();
        let out = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async {
                if calls.fetch_add(1, Ordering::SeqCst) < 12 {
                    Err(TestErr::Transient)
                } else {
                    Ok(())
                }
            },
            classify,
        )
        .await;
        assert!(
            matches!(out, RetryOutcome::Done { retries: 12, .. }),
            "{out:?}"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(241));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_after_hint_wins_when_larger() {
        let metrics = MetricsRegistry::new();
        let (_tx, stop) = watch::channel(false);
        let calls = AtomicU32::new(0);
        let started = tokio::time::Instant::now();
        let _ = retry_in_place(
            &stop,
            RetryBackoff::default(),
            &report(&metrics),
            || async {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err(TestErr::TransientAfter(Duration::from_secs(5)))
                } else {
                    Ok(())
                }
            },
            classify,
        )
        .await;
        assert_eq!(started.elapsed(), Duration::from_secs(5));
    }
}
