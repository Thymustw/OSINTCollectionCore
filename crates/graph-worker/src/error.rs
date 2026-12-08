//! graph-worker 錯誤。訊息要指出下一步做什麼，不要只把底層例外原文丟出來。

use core_events::EventError;
use storage_core::StorageError;

#[derive(Debug, thiserror::Error)]
pub enum GraphWorkerError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Event(#[from] EventError),
    #[error(
        "relationship.changed payload 缺少 `{field}`。\
         請確認 entity-worker／merge 送出的 envelope.payload 含 relationship_id、\
         source_object_id、target_object_id、change_kind"
    )]
    MissingField { field: String },
    #[error(
        "relationship.changed 的 change_kind `{got}` 不是 upserted 或 deleted。\
         請確認生產者沒有自己發明第三種值；這則事件不會寫進圖，也不該被當成成功"
    )]
    InvalidChangeKind { got: String },
    /// `cooccurrence.changed` payload 違反契約（`core_events::CooccurrenceChanged`）。
    /// 重送結果一樣，呼叫端應寫 failed_events 後提交 offset，不重試。
    #[error(
        "cooccurrence.changed payload 不合格：{reason}。\
         這則事件不會寫進圖；請檢查 cooccurrence-worker 的 CooccurrenceChanged::split 是否被繞過"
    )]
    InvalidCooccurrencePayload { reason: String },
    #[error("{message}")]
    Configuration { message: String },
    /// 收到停止訊號，在兩頁之間中斷。已寫進圖的邊保留（重建是冪等 upsert），重新觸發即可補完。
    #[error(
        "收到停止訊號（SIGTERM／SIGINT），rebuild 在掃過 {scanned} 筆後中斷。\
         已寫入的邊保留；重新 POST /api/v1/graph/rebuild 即可補完"
    )]
    Interrupted { scanned: u64 },
}

impl GraphWorkerError {
    /// 這則事件本身壞掉（重送也一樣壞），應寫 failed_events 並提交 offset。
    /// 其餘錯誤（Neo4j／PostgreSQL 暫時失敗）不提交，讓 broker 重送。
    #[must_use]
    pub fn is_poison(&self) -> bool {
        matches!(self, Self::InvalidCooccurrencePayload { .. })
    }
}
