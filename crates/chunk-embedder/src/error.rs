//! chunk-embedder 錯誤。

use core_events::{ErrorClass, EventError};
use storage_core::StorageError;
use uuid::Uuid;

use crate::inference::InferenceError;

#[derive(Debug, thiserror::Error)]
pub enum ChunkEmbedderError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Event(#[from] EventError),
    #[error(transparent)]
    Inference(#[from] InferenceError),
    #[error("document.chunked payload 缺少 `{field}`")]
    MissingField { field: String },
    #[error(
        "文件 {document_id} 的段落寫入 OpenSearch 有 {errors} 筆失敗（第一筆：{first}）。\
         mapping 不符要 --rebuild --drop；暫時性錯誤重送事件即可"
    )]
    Bulk {
        document_id: Uuid,
        errors: u32,
        first: String,
        /// 失敗的每一筆都是 429／502／503／504（[`storage_core::BulkFailure::is_retryable`]）。
        /// `false` 代表至少有一筆是 400 這類重送也一樣的失敗。
        all_retryable: bool,
    },
    /// 收到停止訊號時正在退避或推論。事件**不提交**，下次啟動重送。
    #[error("收到停止訊號，這份文件未完成，下次啟動會重送")]
    Stopped,
    #[error("{message}")]
    Configuration { message: String },
}

impl ChunkEmbedderError {
    /// 事件 consumer 的錯誤分類（KNOWN_GAPS §32，`core_events::retry_in_place`）。
    ///
    /// | 錯誤 | 分類 | 依據 |
    /// |---|---|---|
    /// | `MissingField` | 永久 | payload 缺 `document_id` |
    /// | `Inference(Permanent)` | 永久 | 推論服務回 400／422（超過 512 token）、回應格式不符 |
    /// | `Bulk { all_retryable: false }` | 永久 | 至少一筆 400（mapping 不符），重送一樣 |
    /// | `Storage(e)` 且 [`StorageError::is_permanent`] | 永久 | 資料違反約束、列解碼失敗 |
    /// | `Inference(Retryable)` | 暫時（帶 `Retry-After`） | 503／429／5xx／連線失敗；正常情況下 `infer_with_backoff` 已在內層無限重試，不會冒到這裡 |
    /// | `Bulk { all_retryable: true }` | 暫時 | 全部是 429／5xx，OpenSearch 過載 |
    /// | `Storage(e)` 其他（PG／OpenSearch 連不上、逾時、`Unknown`） | 暫時 | 不確定時歸暫時性 |
    /// | `Event`／`Configuration` | 暫時 | 環境問題 |
    /// | `Stopped` | 中斷 | 收到停止訊號，不 commit |
    #[must_use]
    pub fn classify(&self) -> ErrorClass {
        match self {
            Self::MissingField { .. }
            | Self::Inference(InferenceError::Permanent { .. })
            | Self::Bulk {
                all_retryable: false,
                ..
            } => ErrorClass::Permanent,
            Self::Storage(err) if err.is_permanent() => ErrorClass::Permanent,
            Self::Inference(InferenceError::Retryable {
                retry_after: Some(after),
                ..
            }) => ErrorClass::TransientAfter(*after),
            Self::Stopped => ErrorClass::Interrupted,
            Self::Inference(InferenceError::Retryable { .. })
            | Self::Bulk { .. }
            | Self::Storage(_)
            | Self::Event(_)
            | Self::Configuration { .. } => ErrorClass::Transient,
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
    use std::time::Duration;

    use super::*;

    #[test]
    fn data_errors_are_poison() {
        for err in [
            ChunkEmbedderError::MissingField {
                field: "document_id".into(),
            },
            ChunkEmbedderError::Inference(InferenceError::Permanent {
                status: 400,
                message: "超過 512 token".into(),
            }),
            ChunkEmbedderError::Bulk {
                document_id: Uuid::nil(),
                errors: 1,
                first: "400".into(),
                all_retryable: false,
            },
            ChunkEmbedderError::Storage(StorageError::ConstraintViolation {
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
            ChunkEmbedderError::Bulk {
                document_id: Uuid::nil(),
                errors: 2,
                first: "429".into(),
                all_retryable: true,
            },
            ChunkEmbedderError::Storage(StorageError::Unavailable {
                backend: "opensearch",
                message: "connection refused".into(),
            }),
            ChunkEmbedderError::Storage(StorageError::Timeout {
                backend: "postgres",
                message: "連線池等待逾時".into(),
            }),
            ChunkEmbedderError::Inference(InferenceError::Retryable {
                reason: "HTTP 503".into(),
                retry_after: None,
            }),
        ] {
            assert!(err.is_transient(), "{err}");
        }
        let err = ChunkEmbedderError::Inference(InferenceError::Retryable {
            reason: "HTTP 503".into(),
            retry_after: Some(Duration::from_secs(7)),
        });
        assert_eq!(
            err.classify(),
            ErrorClass::TransientAfter(Duration::from_secs(7))
        );
    }

    #[test]
    fn stopped_is_interrupted() {
        assert_eq!(
            ChunkEmbedderError::Stopped.classify(),
            ErrorClass::Interrupted
        );
    }
}
