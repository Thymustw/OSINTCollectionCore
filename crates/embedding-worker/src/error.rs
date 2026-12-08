//! embedding-worker 錯誤。訊息要指出下一步做什麼，不要只把底層例外原文丟出來。

use core_events::{ErrorClass, EventError};
use storage_core::StorageError;

#[derive(Debug, thiserror::Error)]
pub enum EmbeddingWorkerError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Event(#[from] EventError),
    #[error(
        "entity.extracted payload 缺少 `{field}`。\
         請確認 entity-worker 送出的 envelope.payload 含 document_id（UUID）\
         與 entity_ids（UUID 陣列）"
    )]
    MissingField { field: String },
    #[error("{message}")]
    Configuration { message: String },
}

impl EmbeddingWorkerError {
    /// 事件 consumer 的錯誤分類（KNOWN_GAPS §32，`core_events::retry_in_place`）。
    ///
    /// | 錯誤 | 分類 | 依據 |
    /// |---|---|---|
    /// | `MissingField`（payload 缺 `document_id`、`entity_ids` 不是陣列） | 永久 | payload 本身壞 |
    /// | `Storage(e)` 且 [`StorageError::is_permanent`] | 永久 | 資料違反約束、列解碼失敗、ml-commons 回應格式不符（`CorruptionSuspected`） |
    /// | `Storage(e)` 其他（PG／OpenSearch 連不上、逾時、heap 斷路器 429、模型未部署 `Configuration`、`Unknown`） | 暫時 | 環境恢復後重做會成功；模型未部署是**每一則**都會失敗的環境問題，卡住讓人修，不要把整段流量倒進 failed_events |
    /// | `Event`／`Configuration`（provider 回的筆數不符、semaphore 關閉） | 暫時 | 環境／實作問題，不是這則事件的錯；不確定時歸暫時性 |
    #[must_use]
    pub fn classify(&self) -> ErrorClass {
        match self {
            Self::MissingField { .. } => ErrorClass::Permanent,
            Self::Storage(err) if err.is_permanent() => ErrorClass::Permanent,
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
    fn payload_and_data_errors_are_poison() {
        for err in [
            EmbeddingWorkerError::MissingField {
                field: "document_id".into(),
            },
            EmbeddingWorkerError::Storage(StorageError::ConstraintViolation {
                message: "x".into(),
            }),
            EmbeddingWorkerError::Storage(StorageError::CorruptionSuspected {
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
            EmbeddingWorkerError::Storage(StorageError::Unavailable {
                backend: "opensearch",
                message: "connection refused".into(),
            }),
            // ml-commons heap 斷路器（429）在 storage-opensearch 映射成 Timeout。
            EmbeddingWorkerError::Storage(StorageError::Timeout {
                backend: "opensearch-ml",
                message: "circuit_breaking_exception".into(),
            }),
            // 模型未部署：環境問題，每一則都會失敗。
            EmbeddingWorkerError::Storage(StorageError::Configuration {
                message: "not deployed".into(),
            }),
            EmbeddingWorkerError::Storage(StorageError::Unknown {
                backend: "postgres",
                message: "?".into(),
            }),
            EmbeddingWorkerError::Configuration {
                message: "embed_batch 回了 1 筆、送出 2 筆".into(),
            },
        ] {
            assert!(err.is_transient(), "{err}");
            assert!(!err.is_poison(), "{err}");
        }
    }
}
