//! cooccurrence-worker 錯誤。訊息要指出下一步做什麼。

use storage_core::StorageError;

#[derive(Debug, thiserror::Error)]
pub enum CooccurrenceWorkerError {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(
        "事件 payload 缺少或無法解析 `{field}`。\
         請確認 entity-worker／chunk-worker 送出的 envelope.payload 含 document_id（UUID 字串）"
    )]
    MissingField { field: String },
    #[error("{message}")]
    Configuration { message: String },
}
