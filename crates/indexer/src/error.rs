//! indexer 錯誤。訊息要指出下一步做什麼，不要只把底層例外原文丟出來。

use core_events::{ErrorClass, EventError};
use storage_core::StorageError;

#[derive(Debug, thiserror::Error)]
pub enum IndexerError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Event(#[from] EventError),
    #[error(
        "entity.extracted payload 缺少 `{field}`。\
         請確認 entity-worker 送出的 envelope.payload 含 document_id"
    )]
    MissingField { field: String },
    #[error(
        "OpenSearch bulk 有 {count} 筆永久性失敗（重試無效），最早一筆：id={id} status={status} {reason}。\
         status 400 多半是 mapping 不符——mapping 是 dynamic:strict，\
         新增欄位必須同時改 crates/indexer/src/schema.rs 並跑 `osint-indexer --rebuild`"
    )]
    BulkPermanentFailure {
        count: usize,
        id: String,
        status: u16,
        reason: String,
    },
    #[error(
        "OpenSearch bulk 連續重試 {attempts} 次仍有暫時性失敗（最後一筆 status={status}）。\
         OpenSearch 可能負載過高：請看 `_cluster/health`、把 [indexer].batch_size 調小，\
         或降低上游採集速率"
    )]
    BulkRetriesExhausted { attempts: u32, status: u16 },
    #[error("{message}")]
    Configuration { message: String },
}

impl IndexerError {
    /// 事件 consumer 的錯誤分類（KNOWN_GAPS §32，`core_events::retry_in_place`）。
    ///
    /// | 錯誤 | 分類 | 依據 |
    /// |---|---|---|
    /// | `MissingField`（payload 缺 `document_id`） | 永久 | payload 本身壞 |
    /// | `BulkPermanentFailure` | 永久 | 400 mapping 不符，重送一樣（`flush` 實際上把逐筆永久失敗放在 `FlushReport`，不回這個錯） |
    /// | `Storage(e)` 且 [`StorageError::is_permanent`] | 永久 | 資料違反約束、列解碼失敗 |
    /// | `BulkRetriesExhausted` | 暫時 | 429／503 重試 `bulk_max_retries` 次仍未好，OpenSearch 過載 |
    /// | `Storage(e)` 其他（PG／OpenSearch 連不上、逾時、bulk 回非 2xx 的 `Unknown`） | 暫時 | 不確定時歸暫時性 |
    /// | `Event`／`Configuration` | 暫時 | 環境問題 |
    #[must_use]
    pub fn classify(&self) -> ErrorClass {
        match self {
            Self::MissingField { .. } | Self::BulkPermanentFailure { .. } => ErrorClass::Permanent,
            Self::Storage(err) if err.is_permanent() => ErrorClass::Permanent,
            Self::Storage(_)
            | Self::Event(_)
            | Self::BulkRetriesExhausted { .. }
            | Self::Configuration { .. } => ErrorClass::Transient,
        }
    }

    /// 這則事件本身壞掉（重送也一樣壞），應寫 failed_events 並提交 offset。
    #[must_use]
    pub fn is_poison(&self) -> bool {
        self.classify() == ErrorClass::Permanent
    }

    /// 環境暫時有問題，應原地退避重試（不讀下一則、不提交）。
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
    fn payload_and_data_errors_are_poison() {
        for err in [
            IndexerError::MissingField {
                field: "document_id".into(),
            },
            IndexerError::BulkPermanentFailure {
                count: 1,
                id: "x".into(),
                status: 400,
                reason: "mapper_parsing_exception".into(),
            },
            IndexerError::Storage(StorageError::ConstraintViolation {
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
            IndexerError::BulkRetriesExhausted {
                attempts: 4,
                status: 429,
            },
            IndexerError::Storage(StorageError::Unavailable {
                backend: "opensearch",
                message: "connection refused".into(),
            }),
            IndexerError::Storage(StorageError::Timeout {
                backend: "postgres",
                message: "連線池等待逾時".into(),
            }),
            IndexerError::Storage(StorageError::Unknown {
                backend: "opensearch",
                message: "bulk upsert 失敗：500".into(),
            }),
        ] {
            assert!(err.is_transient(), "{err}");
            assert!(!err.is_poison(), "{err}");
        }
    }
}
