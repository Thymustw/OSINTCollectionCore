//! `entity.extracted`／`document.chunked` → 段落 ↔ 實體對應與共現配對（ADR-016 D9 M3）
//! → `chunk_entities`／`entity_cooccurrences`。
//!
//! 兩個事件誰先到都可以：收到任一則就做「就緒檢查」（有 `entity_extracted` claim 且有段落），
//! 兩者都齊才對應，缺一就 ack 不做、等另一則事件。配對規則在 `cooccurrence` crate；
//! 這裡只負責讀輸入、呼叫純函式、交給 storage 原子取代。
//! 設計與營運細節見 `docs/developer/cooccurrence.md`（M3 一節）。

mod error;
mod health;
mod service;

pub use error::CooccurrenceWorkerError;
pub use health::serve as serve_health;
pub use service::{CooccurrenceWorker, MapOutcome, RebuildReport, WaitingReason};
