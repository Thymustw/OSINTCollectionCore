//! graph-worker 錯誤。訊息要指出下一步做什麼，不要只把底層例外原文丟出來。

use core_events::{ErrorClass, EventError};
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
    /// 事件 consumer 的錯誤分類（KNOWN_GAPS §32，`core_events::retry_in_place`）。
    ///
    /// | 錯誤 | 分類 | 依據 |
    /// |---|---|---|
    /// | `MissingField`／`InvalidChangeKind`／`InvalidCooccurrencePayload` | 永久 | payload 本身壞，重送一樣壞 |
    /// | `Storage(e)` 且 [`StorageError::is_permanent`] | 永久 | 資料違反約束、列解碼失敗 |
    /// | `Storage(e)` 其他（Neo4j／PG 連不上、逾時、連線池逾時、Unknown） | 暫時 | 環境恢復後重做會成功；不確定的也歸這裡 |
    /// | `Event`／`Configuration` | 暫時 | 環境問題，不是這則事件的錯 |
    /// | `Interrupted` | 中斷 | 收到停止訊號（只有 rebuild 路徑會回） |
    #[must_use]
    pub fn classify(&self) -> ErrorClass {
        match self {
            Self::MissingField { .. }
            | Self::InvalidChangeKind { .. }
            | Self::InvalidCooccurrencePayload { .. } => ErrorClass::Permanent,
            Self::Storage(err) if err.is_permanent() => ErrorClass::Permanent,
            Self::Interrupted { .. } => ErrorClass::Interrupted,
            Self::Storage(_) | Self::Event(_) | Self::Configuration { .. } => ErrorClass::Transient,
        }
    }

    /// 這則事件本身壞掉（重送也一樣壞），應寫 failed_events 並提交 offset。
    #[must_use]
    pub fn is_poison(&self) -> bool {
        self.classify() == ErrorClass::Permanent
    }

    /// 環境暫時有問題，應原地退避重試同一則（不讀下一則、不提交）。
    #[must_use]
    pub fn is_transient(&self) -> bool {
        matches!(
            self.classify(),
            ErrorClass::Transient | ErrorClass::TransientAfter(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_errors_are_poison() {
        for err in [
            GraphWorkerError::MissingField {
                field: "relationship_id".into(),
            },
            GraphWorkerError::InvalidChangeKind { got: "x".into() },
            GraphWorkerError::InvalidCooccurrencePayload {
                reason: "a ≥ b".into(),
            },
            GraphWorkerError::Storage(StorageError::ConstraintViolation {
                message: "x".into(),
            }),
            GraphWorkerError::Storage(StorageError::CorruptionSuspected {
                message: "x".into(),
            }),
        ] {
            assert!(err.is_poison(), "{err}");
            assert!(!err.is_transient(), "{err}");
        }
    }

    #[test]
    fn backend_errors_are_transient() {
        for err in [
            GraphWorkerError::Storage(StorageError::Unavailable {
                backend: "neo4j",
                message: "connection refused".into(),
            }),
            GraphWorkerError::Storage(StorageError::Timeout {
                backend: "postgres",
                message: "連線池等待逾時".into(),
            }),
            // 不確定的錯誤歸暫時性。
            GraphWorkerError::Storage(StorageError::Unknown {
                backend: "neo4j",
                message: "?".into(),
            }),
            GraphWorkerError::Configuration {
                message: "x".into(),
            },
        ] {
            assert!(err.is_transient(), "{err}");
            assert!(!err.is_poison(), "{err}");
        }
    }

    #[test]
    fn interrupted_is_neither() {
        let err = GraphWorkerError::Interrupted { scanned: 1 };
        assert_eq!(err.classify(), ErrorClass::Interrupted);
        assert!(!err.is_poison() && !err.is_transient());
    }
}
