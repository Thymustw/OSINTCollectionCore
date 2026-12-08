//! V0.3 transactional outbox 的 typed payload。
//!
//! V0.3 的八個結構與 ADR-016 D9 的 `cooccurrence.changed` 是 `event_outbox.payload`／envelope `payload` 的契約。
//! **不**發 `seed.updated`（沒有更新 seed 的 API）與 `discovery.requested`
//! （`job.dispatched` 已經覆蓋派工；兩邊都發會讓未來的消費者跑兩次）。

use chrono::{DateTime, Utc};
use core_model::{Candidate, Job, JobStatus, Seed};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::topics::EventTopic;

/// 預設 partition key：有 collection 就用它（同一調查的事件進同一 partition），
/// 否則用這筆事件的主體 id。見 `TECH_STACK.md` §6。
#[must_use]
pub fn partition_key(collection_id: Option<Uuid>, fallback: Uuid) -> String {
    collection_id.unwrap_or(fallback).to_string()
}

/// 序列化失敗在這些結構上幾乎不可能（欄位都是基本型別）。呼叫端仍應處理錯誤。
pub fn to_payload_value<T: Serialize>(payload: &T) -> Result<serde_json::Value, serde_json::Error> {
    serde_json::to_value(payload)
}

/// `seed.created`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SeedCreated {
    pub seed_id: Uuid,
    pub collection_id: Option<Uuid>,
    pub seed_type: String,
    pub value: String,
    pub entity_id: Option<Uuid>,
    pub origin: String,
    pub status: String,
    pub priority: i32,
    pub confidence: f64,
    pub depth: i32,
    pub created_at: DateTime<Utc>,
}

impl SeedCreated {
    #[must_use]
    pub fn from_seed(seed: &Seed) -> Self {
        Self {
            seed_id: seed.id,
            collection_id: seed.collection_id,
            seed_type: serde_name(&seed.seed_type),
            value: seed.value.clone(),
            entity_id: seed.entity_id,
            origin: serde_name(&seed.origin),
            status: seed.status.clone(),
            priority: seed.priority,
            confidence: seed.confidence,
            depth: seed.depth,
            created_at: seed.created_at,
        }
    }

    #[must_use]
    pub fn topic() -> EventTopic {
        EventTopic::SeedCreated
    }

    #[must_use]
    pub fn partition_key(&self) -> String {
        partition_key(self.collection_id, self.seed_id)
    }
}

/// `candidate.created`／`candidate.approved`／`candidate.rejected` 共用欄位。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CandidateLifecycle {
    pub candidate_id: Uuid,
    pub collection_id: Option<Uuid>,
    pub candidate_type: String,
    pub value: String,
    pub normalized_value: String,
    pub status: String,
    pub discovery_method: String,
    pub discovered_by: String,
    pub confidence: f64,
    pub score: f64,
    pub depth: i32,
    pub created_at: DateTime<Utc>,
    pub reviewed_at: Option<DateTime<Utc>>,
}

impl CandidateLifecycle {
    #[must_use]
    pub fn from_candidate(candidate: &Candidate) -> Self {
        Self {
            candidate_id: candidate.id,
            collection_id: candidate.collection_id,
            candidate_type: serde_name(&candidate.candidate_type),
            value: candidate.value.clone(),
            normalized_value: candidate.normalized_value.clone(),
            status: serde_name(&candidate.status),
            discovery_method: candidate.discovery_method.clone(),
            discovered_by: candidate.discovered_by.clone(),
            confidence: candidate.confidence,
            score: candidate.score,
            depth: candidate.depth,
            created_at: candidate.created_at,
            reviewed_at: candidate.reviewed_at,
        }
    }

    #[must_use]
    pub fn partition_key(&self) -> String {
        partition_key(self.collection_id, self.candidate_id)
    }
}

/// `discovery.completed`（成功與失敗都走這個 topic，用 `status` 區分）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DiscoveryCompleted {
    pub job_id: Uuid,
    /// `completed` 或 `failed`。
    pub status: String,
    pub collection_id: Option<Uuid>,
    pub entity_id: Option<Uuid>,
    pub error: Option<String>,
    pub completed_at: DateTime<Utc>,
}

impl DiscoveryCompleted {
    #[must_use]
    pub fn from_job(job: &Job) -> Self {
        let params = job.parameters.as_ref();
        Self {
            job_id: job.id,
            status: serde_name(&job.status),
            collection_id: uuid_from_params(params, "collection_id"),
            entity_id: uuid_from_params(params, "entity_id"),
            error: job.error.clone(),
            completed_at: job.completed_at.unwrap_or_else(Utc::now),
        }
    }

    #[must_use]
    pub fn topic() -> EventTopic {
        EventTopic::DiscoveryCompleted
    }

    #[must_use]
    pub fn partition_key(&self) -> String {
        partition_key(self.collection_id, self.job_id)
    }

    /// 只在終態 `completed`／`failed` 時該發這個事件。
    #[must_use]
    pub fn should_emit(status: JobStatus) -> bool {
        matches!(status, JobStatus::Completed | JobStatus::Failed)
    }
}

/// `ai.requested`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AiRequested {
    pub ai_run_id: Uuid,
    pub task_type: String,
    pub model: String,
    pub collection_id: Option<Uuid>,
    pub resolution_candidate_id: Option<Uuid>,
    pub requested_at: DateTime<Utc>,
}

impl AiRequested {
    #[must_use]
    pub fn topic() -> EventTopic {
        EventTopic::AiRequested
    }

    #[must_use]
    pub fn partition_key(&self) -> String {
        partition_key(self.collection_id, self.ai_run_id)
    }
}

/// `ai.completed`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AiCompleted {
    pub ai_run_id: Uuid,
    pub task_type: String,
    pub model: String,
    pub tokens: i64,
    pub duration_ms: i64,
    pub confidence: f64,
    pub parsed_same_entity: Option<bool>,
    pub collection_id: Option<Uuid>,
}

impl AiCompleted {
    #[must_use]
    pub fn topic() -> EventTopic {
        EventTopic::AiCompleted
    }

    #[must_use]
    pub fn partition_key(&self) -> String {
        partition_key(self.collection_id, self.ai_run_id)
    }
}

/// `ai.failed`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AiFailed {
    pub ai_run_id: Uuid,
    pub task_type: String,
    pub model: String,
    /// `admission`／`http`／`parse`／`quota_exceeded`／`quota_unavailable`／
    /// `unsupported`／`other`。
    pub error_kind: String,
    pub error_message: String,
    pub duration_ms: i64,
    pub collection_id: Option<Uuid>,
}

impl AiFailed {
    #[must_use]
    pub fn topic() -> EventTopic {
        EventTopic::AiFailed
    }

    #[must_use]
    pub fn partition_key(&self) -> String {
        partition_key(self.collection_id, self.ai_run_id)
    }
}

/// `cooccurrence.changed` 每則最多帶幾對。超過切成多則（`part`／`parts`）。
///
/// 500 對 × 每對兩個 UUID 字串（約 80 bytes）≈ 40 KB，遠低於 Redpanda 預設 1 MB 訊息上限，
/// 也讓 consumer 回 PG 重讀一則的工作量有界。單份文件抽取上限 500 個實體，理論上最多
/// C(500, 2) = 124,750 對 → 250 則；實務上 K（單段實體上限）會把配對數壓得遠低於此。
pub const COOCCURRENCE_CHANGED_MAX_PAIRS: usize = 500;

/// `cooccurrence.changed`（ADR-016 D9 M4-2）。
///
/// 一份文件重新對應後，`document_count` **有變**的配對（含新增、遞減、歸零刪除）。
/// **不帶計數**：consumer（M4-3 graph-worker）收到後回 PostgreSQL 讀 `entity_cooccurrences`
/// 的當下值，所以事件重送、亂序都不影響正確性——事件只是「這幾對要重讀」的通知。
///
/// 配對多於 [`COOCCURRENCE_CHANGED_MAX_PAIRS`] 時切成多則，`part` 從 1 起算、`parts` 是總則數；
/// 各則的 `pairs` 互不重疊、聯集等於這次的變動集合。delta 為空不發。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CooccurrenceChanged {
    pub document_id: Uuid,
    /// 每對 `[a, b]`，`a < b`（UUID 位元組序，同 `storage_core::EntityPair`），整則依 (a, b) 升序、無重複。
    pub pairs: Vec<[Uuid; 2]>,
    /// 第幾則，1 起算。
    pub part: u32,
    /// 這次變動總共切成幾則（≥ 1）。
    pub parts: u32,
}

/// `pairs` 對配對會切成幾則。純計算、不配置，給上限檢查與測試用。
#[must_use]
pub fn cooccurrence_changed_part_count(pairs: usize) -> usize {
    pairs.div_ceil(COOCCURRENCE_CHANGED_MAX_PAIRS)
}

impl CooccurrenceChanged {
    #[must_use]
    pub fn topic() -> EventTopic {
        EventTopic::CooccurrenceChanged
    }

    /// partition key = `document_id`。偏離 `TECH_STACK.md`「entity → entity_id」的預設：
    /// 一則涵蓋多個 entity，沒有單一 entity_id 可用；consumer 回 PG 讀當下值，正確性不依賴順序。
    #[must_use]
    pub fn partition_key(&self) -> String {
        self.document_id.to_string()
    }

    /// 把一份文件的變動配對切成 0..N 則。
    ///
    /// 輸入會先正規化：每對排成 `a < b`、自環（`a == b`）丟掉、重複去除、依 (a, b) 排序。
    /// 所以輸出保證每則 `a < b`、跨則無重複、聯集＝正規化後的輸入。輸入為空回空 Vec（不發事件）。
    #[must_use]
    pub fn split(document_id: Uuid, pairs: impl IntoIterator<Item = (Uuid, Uuid)>) -> Vec<Self> {
        let normalized: std::collections::BTreeSet<[Uuid; 2]> = pairs
            .into_iter()
            .filter_map(|(x, y)| match x.cmp(&y) {
                std::cmp::Ordering::Less => Some([x, y]),
                std::cmp::Ordering::Greater => Some([y, x]),
                std::cmp::Ordering::Equal => None,
            })
            .collect();
        let parts = cooccurrence_changed_part_count(normalized.len());
        // 單份文件理論上限 250 則（見常數說明），u32 不可能溢位；真的溢位代表上游失控，夾住而非 panic。
        let parts_u32 = u32::try_from(parts).unwrap_or(u32::MAX);
        let all: Vec<[Uuid; 2]> = normalized.into_iter().collect();
        all.chunks(COOCCURRENCE_CHANGED_MAX_PAIRS)
            .enumerate()
            .map(|(i, chunk)| Self {
                document_id,
                pairs: chunk.to_vec(),
                part: u32::try_from(i + 1).unwrap_or(u32::MAX),
                parts: parts_u32,
            })
            .collect()
    }
}

fn serde_name<T: Serialize>(value: &T) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        Ok(other) => other.to_string(),
        Err(_) => "unknown".into(),
    }
}

fn uuid_from_params(params: Option<&serde_json::Value>, key: &str) -> Option<Uuid> {
    params
        .and_then(|p| p.get(key))
        .and_then(serde_json::Value::as_str)
        .and_then(|s| Uuid::parse_str(s).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use core_model::{CandidateStatus, CandidateType, SeedOrigin, SeedType};
    use serde_json::json;

    fn ts() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 11, 4, 12, 0, 0).unwrap()
    }

    #[test]
    fn partition_key_prefers_collection() {
        let collection = Uuid::now_v7();
        let fallback = Uuid::now_v7();
        assert_eq!(
            partition_key(Some(collection), fallback),
            collection.to_string()
        );
        assert_eq!(partition_key(None, fallback), fallback.to_string());
    }

    #[test]
    fn seed_created_round_trip() {
        let seed = Seed {
            id: Uuid::now_v7(),
            collection_id: Some(Uuid::now_v7()),
            seed_type: SeedType::Domain,
            value: "example.com".into(),
            entity_id: None,
            priority: 1,
            confidence: 0.9,
            origin: SeedOrigin::Manual,
            status: "pending".into(),
            depth: 0,
            created_at: ts(),
        };
        let payload = SeedCreated::from_seed(&seed);
        let value = to_payload_value(&payload).unwrap();
        assert_eq!(value["seed_id"], json!(seed.id));
        assert_eq!(value["seed_type"], json!("domain"));
        assert_eq!(value["origin"], json!("manual"));
        assert_eq!(
            payload.partition_key(),
            seed.collection_id.unwrap().to_string()
        );
        let back: SeedCreated = serde_json::from_value(value).unwrap();
        assert_eq!(back, payload);
    }

    #[test]
    fn candidate_lifecycle_round_trip() {
        let candidate = Candidate {
            id: Uuid::now_v7(),
            candidate_type: CandidateType::Url,
            value: "https://example.com/a".into(),
            normalized_value: "https://example.com/a".into(),
            collection_id: None,
            discovered_by: "test".into(),
            discovery_method: "graph_expansion".into(),
            confidence: 0.4,
            score: 0.4,
            status: CandidateStatus::Approved,
            depth: 1,
            created_at: ts(),
            reviewed_at: Some(ts()),
        };
        let payload = CandidateLifecycle::from_candidate(&candidate);
        let value = to_payload_value(&payload).unwrap();
        assert_eq!(value["status"], json!("approved"));
        assert_eq!(value["candidate_type"], json!("url"));
        assert_eq!(payload.partition_key(), candidate.id.to_string());
        let back: CandidateLifecycle = serde_json::from_value(value).unwrap();
        assert_eq!(back, payload);
    }

    #[test]
    fn discovery_completed_reads_job_parameters() {
        let collection_id = Uuid::now_v7();
        let entity_id = Uuid::now_v7();
        let job = Job {
            id: Uuid::now_v7(),
            job_type: "discovery_run".into(),
            status: JobStatus::Failed,
            correlation_id: None,
            created_at: ts(),
            started_at: Some(ts()),
            completed_at: Some(ts()),
            retry_count: 0,
            error: Some("depth 超限".into()),
            parameters: Some(json!({
                "collection_id": collection_id,
                "entity_id": entity_id,
                "depth": 3
            })),
        };
        let payload = DiscoveryCompleted::from_job(&job);
        assert_eq!(payload.status, "failed");
        assert_eq!(payload.collection_id, Some(collection_id));
        assert_eq!(payload.entity_id, Some(entity_id));
        assert_eq!(payload.partition_key(), collection_id.to_string());
        assert!(DiscoveryCompleted::should_emit(JobStatus::Completed));
        assert!(DiscoveryCompleted::should_emit(JobStatus::Failed));
        assert!(!DiscoveryCompleted::should_emit(JobStatus::Running));
    }

    #[test]
    fn ai_payloads_use_run_id_when_no_collection() {
        let id = Uuid::now_v7();
        let requested = AiRequested {
            ai_run_id: id,
            task_type: "classification".into(),
            model: "local".into(),
            collection_id: None,
            resolution_candidate_id: Some(Uuid::now_v7()),
            requested_at: ts(),
        };
        assert_eq!(requested.partition_key(), id.to_string());
        let failed = AiFailed {
            ai_run_id: id,
            task_type: "classification".into(),
            model: "local".into(),
            error_kind: "admission".into(),
            error_message: "AI admission 被拒".into(),
            duration_ms: 12,
            collection_id: None,
        };
        assert_eq!(failed.partition_key(), id.to_string());
    }

    fn ids(n: usize) -> Vec<Uuid> {
        // 遞增的 UUID：from_u128 讓順序可預期，不依賴時間。
        (0..n).map(|i| Uuid::from_u128(i as u128 + 1)).collect()
    }

    /// n 個實體能湊出的前 `want` 對（每對 i < j），故意以 (大, 小) 順序餵入，驗正規化。
    fn reversed_pairs(want: usize) -> Vec<(Uuid, Uuid)> {
        // 最少需要 k 個實體使 C(k,2) ≥ want。
        let mut k = 2;
        while k * (k - 1) / 2 < want {
            k += 1;
        }
        let e = ids(k);
        let mut out = Vec::with_capacity(want);
        'outer: for i in 0..k {
            for j in (i + 1)..k {
                if out.len() == want {
                    break 'outer;
                }
                out.push((e[j], e[i]));
            }
        }
        out
    }

    fn assert_split_invariants(input: &[(Uuid, Uuid)], msgs: &[CooccurrenceChanged], doc: Uuid) {
        let expected: std::collections::BTreeSet<[Uuid; 2]> = input
            .iter()
            .filter(|(x, y)| x != y)
            .map(|(x, y)| if x < y { [*x, *y] } else { [*y, *x] })
            .collect();
        let mut union = std::collections::BTreeSet::new();
        let mut total = 0;
        for (i, m) in msgs.iter().enumerate() {
            assert_eq!(m.document_id, doc);
            assert_eq!(m.part as usize, i + 1, "part 從 1 起算且連續");
            assert_eq!(m.parts as usize, msgs.len());
            assert!(!m.pairs.is_empty(), "不該有空的一則");
            assert!(m.pairs.len() <= COOCCURRENCE_CHANGED_MAX_PAIRS);
            for p in &m.pairs {
                assert!(p[0] < p[1], "每對要 a < b：{p:?}");
                union.insert(*p);
            }
            total += m.pairs.len();
        }
        assert_eq!(total, union.len(), "跨則不可重複");
        assert_eq!(union, expected, "聯集要等於輸入");
    }

    #[test]
    fn cooccurrence_changed_split_sizes() {
        let doc = Uuid::now_v7();
        for (n, want_parts) in [(0, 0), (1, 1), (500, 1), (501, 2), (1_225, 3)] {
            let input = reversed_pairs(n);
            assert_eq!(input.len(), n);
            let msgs = CooccurrenceChanged::split(doc, input.iter().copied());
            assert_eq!(msgs.len(), want_parts, "{n} 對應切成 {want_parts} 則");
            assert_eq!(cooccurrence_changed_part_count(n), want_parts);
            assert_split_invariants(&input, &msgs, doc);
        }
        // 1,000,000 對只算則數，不真的配置。
        assert_eq!(cooccurrence_changed_part_count(1_000_000), 2_000);
        assert_eq!(cooccurrence_changed_part_count(1_000_001), 2_001);
    }

    #[test]
    fn cooccurrence_changed_split_normalizes_dedups_and_drops_self_loops() {
        let doc = Uuid::now_v7();
        let e = ids(3);
        let input = vec![(e[1], e[0]), (e[0], e[1]), (e[2], e[2]), (e[2], e[0])];
        let msgs = CooccurrenceChanged::split(doc, input.iter().copied());
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].pairs, vec![[e[0], e[1]], [e[0], e[2]]]);
        assert_split_invariants(&input, &msgs, doc);
        // 只有自環 → 等同空 → 不發。
        assert!(CooccurrenceChanged::split(doc, [(e[0], e[0])]).is_empty());
    }

    #[test]
    fn cooccurrence_changed_round_trip_and_partition_key() {
        let doc = Uuid::now_v7();
        let e = ids(2);
        let payload = CooccurrenceChanged {
            document_id: doc,
            pairs: vec![[e[0], e[1]]],
            part: 1,
            parts: 1,
        };
        let value = to_payload_value(&payload).unwrap();
        assert_eq!(
            value,
            json!({
                "document_id": doc,
                "pairs": [[e[0], e[1]]],
                "part": 1,
                "parts": 1
            })
        );
        let back: CooccurrenceChanged = serde_json::from_value(value).unwrap();
        assert_eq!(back, payload);
        assert_eq!(payload.partition_key(), doc.to_string());
        assert_eq!(
            CooccurrenceChanged::topic().as_str(),
            "cooccurrence.changed"
        );
    }
}
