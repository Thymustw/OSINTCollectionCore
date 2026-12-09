# AI 輔助自動核准（ADR-012）

完整設計決策與例外理由見 `docs/adr/ADR-012-ai-assisted-auto-approval.md`。
本文件是操作指南，著重在「如何設定、如何查證、如何恢復」，不重複 ADR 的完整論述。

```text
功能範圍：crates/resolver/src/auto_approval.rs（AutoApprovalEvaluator、AutoApprovalConfig、AutoApprovalOutcome）
          crates/ai-gateway/（LlmProvider trait、OpenAiCompatibleLlmProvider、MockLlmProvider、UnsupportedLlmProvider）
          crates/core-api/src/resources/merge.rs（整合進 POST /api/v1/entities/{id}/resolve）
```

## 這是什麼

`POST /api/v1/entities/{id}/resolve` 執行五個 Postgres-only 掃描方法後，多一步：
評估目標 Entity 全部 Pending 候選（含這次新寫入的、以及之前已存在的），
高信心的直接自動 merge，中間帶的交給本地 Qwen LLM 判斷。

**功能預設關閉**（`[auto_approval].enabled = false`）。關閉時行為與 ADR-012 之前完全一致——
所有候選維持 `Pending`，不做任何自動 merge。

這是對 `CLAUDE.md §5`「AI output cannot directly override policy/identity decisions」的
**刻意例外**——理由、範圍、安全網記錄在 ADR-012，不在這裡重複。

## 三段信心判斷

`AutoApprovalEvaluator::evaluate_pair` 的實際執行順序如下：

```
候選群組（同一對 Entity、可能多筆不同 method）
   ↓
只留 method 在 eligible_methods 白名單內的候選（ADR-018 Q7）
   ├─ 一筆都不剩 → Pending（reason「沒有 eligible_methods 白名單內的候選」）
   ↓
取分數最高一筆為代表（best）
   ↓
┌─ best.score < llm_review_score（預設 0.70）
│     → Pending（不查 Entity、不打 LLM，最快回傳路徑）
│
├─ best.score 在 [llm_review_score, auto_confirm_score) 中間帶
│   ├─ 跨 entity_type → Pending（execute_merge 本身也會擋，這裡先防禦）
│   ├─ 讀取 Entity 失敗 → Pending
│   ├─ 呼叫 LLM（若 llm.enabled = false → provider 直接回 Unsupported → Pending）
│   │   ├─ LLM 失敗（Transient/Permanent/InvalidResponse/Unsupported）→ Pending
│   │   ├─ LLM 回應解析失敗（same_entity 欄位缺失或非 bool）→ Pending
│   │   ├─ LLM 判定 same_entity = false → Pending
│   │   └─ LLM 判定 same_entity = true → 走 commit_auto_merge
│
└─ best.score >= auto_confirm_score（預設 0.95）
    ├─ 跨 entity_type → Pending
    ├─ 讀取 Entity 失敗 → Pending
    └─ 不問 LLM → 直接走 commit_auto_merge
```

`commit_auto_merge` 成功後：
1. 呼叫 `execute_merge_with_audit`（寫 `merge_history`，含 `auto_approval_audit` JSON）。
   merge 在**同一筆交易**裡把這對 Entity 的所有 pending 候選（不論 method、不論在不在
   白名單）標為 `AutoConfirmed`（ADR-018 M-a，見 `docs/developer/merge.md`）。
   以前是 merge commit 後在交易外逐筆補寫、失敗只記 error，已移除。
2. 回傳 `AutoApprovalOutcome::Merged { merge_history_id }`

`auto_approval_audit.all_candidate_scores` 只列**白名單內**的候選——白名單外的候選
不是判斷依據，不該出現在「為什麼 merge」的紀錄裡。

任何步驟失敗（包含 merge 本身失敗）都收斂成 `AutoApprovalOutcome::Pending`，不往上拋錯誤。
這是刻意設計：`CLAUDE.md §5`「AI failure must not block base ingestion」。

LLM 路徑會寫 transactional outbox（`source_service = resolver`）：

- 打模型**之前**獨立寫 `ai.requested`（與 completed 不能同一交易：中間有遠端 HTTP）。
- 寫 `AiRun` 的同一交易寫 `ai.completed` 或 `ai.failed`。
- 高信心路徑不打模型，不發 AI 事件。
- HTTP 成功但 JSON 解不出 `same_entity` 仍發 `ai.completed`（`parsed_same_entity: null`），不改走 failed。
- `ai.requested` 先獨立 commit。若後續 `put_ai_run` 交易失敗，會留下沒有 `ai.completed`／`ai.failed` 的孤兒 `ai.requested`（`ai_run_id` 對得上，但沒有對應的 AiRun 列）。

契約見 `docs/developer/events.md`。

### 候選分組邏輯

`maybe_evaluate_auto_approval` 呼叫 `group_candidates_for_auto_approval`：

- 把目標 Entity id 視為 survivor，另一端視為 merged。
- 依「另一端 Entity id」分組（同一對可能有多個 method 各一筆候選）。
- 去重（同 candidate id 只留一筆）。
- 依「另一端 id」升序排列，讓分組順序是決定性的
  （否則 `max_auto_merges_per_resolve` 上限砍到哪幾對會不確定）。

每組呼叫一次 `evaluate_pair`，直到 `auto_merged_pairs >= max_auto_merges_per_resolve` 才停。

### LLM 回應解析

LLM 預期回傳以下格式的 JSON：

```json
{"same_entity": true, "reasoning": "..."}
```

`parse_llm_verdict` 容錯處理：
- 去掉 ` ```json ... ``` ` markdown fence（大小寫都接受）
- 找第一個平衡的 `{...}` JSON object（允許前後有說明文字）
- 只讀 `same_entity` 欄位（布林值），忽略其他欄位

解析失敗（欄位缺失、型別不對、不是合法 JSON）→ `Pending`，不是錯誤。

**注意**：解析邏輯對真實 vLLM／llama.cpp 的回應格式**尚未用真實服務實測過**，
只用 wiremock 假 server 驗過（`openai.rs` 說明這一點）。

## Config 欄位說明

### `[auto_approval]`

| 欄位 | 預設值 | 意義 |
|---|---|---|
| `enabled` | `false` | 主開關。`false` 時此 section 其他所有欄位都不生效 |
| `auto_confirm_score` | `0.95` | ⚠️ 分數 ≥ 此值直接自動核准，不問 LLM。⚠️ 未驗證，見下方警告 |
| `llm_review_score` | `0.70` | ⚠️ 分數在 `[llm_review_score, auto_confirm_score)` 送 LLM。⚠️ 未驗證，見下方警告 |
| `max_auto_merges_per_resolve` | `3` | 單次 `resolve_entity` 呼叫最多觸發幾筆自動 merge，防止連環效應 |
| `survivor_strategy` | `"source"` | 自動核准後的 survivor 選擇策略。V0.2 只有 `"source"`（呼叫 `resolve_entity` 的目標 Entity 存活） |
| `eligible_methods` | SPEC §6 十種既有方法 | 可參與自動核准的 method 白名單（ADR-018 Q7），見下節 |

### `eligible_methods`（ADR-018 Q7）

白名單外的候選**完全不影響**自動核准：不參與取最高分、不能觸發 merge、不出現在稽核分數清單。

預設值：`exact_identifier`、`normalized_name`、`alias`、`domain`、`url`、`account_handle`、
`email`、`external_id`、`semantic_similarity`、`graph_context`——也就是 ADR-018 之前全部
既有方法，維持既有行為不變。其中現況真的會寫候選的是 `exact_identifier`（entity-worker）、
`normalized_name`／`alias`／`domain`／`account_handle`（resolve_entity；M-c 起 resolve_entity 另會寫
`reference_list` 候選，但它不在白名單內）；`semantic_similarity`
在 API 組裝的是 unsupported embedder（回空）；`graph_context` 走獨立 endpoint，不進
自動核准評估（ADR-012 Decision 11）；`url`／`email`／`external_id` 沒有產生者。

ADR-018 的 `reference_list`／`external_decision`／`local_llm_review` 預設**不在**白名單
（owner 裁決 Q7）。組裝端（`core-api`、`stix-worker`）啟動時呼叫
`resolver::vet_eligible_methods`：

| 設定 | 行為 |
|---|---|
| 含未知名稱（不在 `core_model::RESOLUTION_METHODS`，例如拼錯） | `error!` 並**強制停用**自動核准。選擇拒絕而不是 warn 後照用：拼錯的名字會讓該 method 靜默失去資格，跑起來不報錯、只是永遠不 merge |
| 含 ADR-018 三種方法 | `warn!`：這讓名單／外部 decision／本機 LLM 的結果可觸發自動 merge，與 CLAUDE.md §5 衝突（ADR-018 Q7） |
| 空清單 | `warn!`：自動核准永遠不會觸發 |

`enabled = false` 時不做這個檢查（不讀的設定不報錯）。

#### `reference_list` 候選為什麼仍是 Pending（ADR-018 M-c，2026-12-09 實測）

M-c 起 `resolve_entity` 會產生 `reference_list` 候選（分數 0.80，歧義時 0.45）。`auto_approval.enabled = true` 時
它仍是 Pending，**擋下它的是白名單，不是分數**。整合測試
`reference_list_candidate_stays_pending_under_auto_approval`（真實 PostgreSQL、走 HTTP）跑三種組裝：

| 組裝 | 結果 |
|---|---|
| 預設白名單、預設門檻（0.95／0.70） | Pending；兩個實體都沒合併；稽核的 `auto_merged_pairs` = 0 |
| 預設白名單、`auto_confirm_score` 與 `llm_review_score` 都降到 0.50 | **仍是 Pending**——0.80 在分數上已夠格，照樣不合併 |
| 對照組：白名單加入 `reference_list`、門檻同為 0.50 | 自動合併（候選 `auto_confirmed`） |

沒有對照組的話，前兩組在「自動核准根本沒在跑」時也會通過。

所以不要用「0.80 低於 0.95」來理解名單候選的安全性：分數低於預設門檻是第二道，白名單才是第一道。
把 `reference_list` 加進白名單之後，只要 `auto_confirm_score` ≤ 0.80 就會**不經 LLM**直接合併；
維持預設 0.95 時，0.80 落在 `[llm_review_score, auto_confirm_score)`，照上方「三段信心判斷」會送 LLM 複核
（這個組合**沒有測試直接驗過**，是由流程推得）。加入白名單等於讓名單投毒可以觸發自動合併，
見 `docs/security/SECURITY_THREAT_MODEL.md`「外部參考名單投毒／竄改」。

### `[auto_approval.llm]`

| 欄位 | 預設值 | 意義 |
|---|---|---|
| `enabled` | `false` | LLM 中間帶審查開關。即使 `auto_approval.enabled = true`，也必須此處為 `true` 才打 LLM |
| `base_url` | `"http://ai-inference:8000/v1"` | OpenAI 相容 endpoint base URL（實際打 `{base_url}/chat/completions`，會去掉尾端 `/`） |
| `model` | `"qwen-primary"` | 對應 `docs/architecture/LOCAL_AI.md` 的 alias `qwen-primary`——這個 alias 是穩定契約，它實際指向哪個模型是部署配置，不寫死在這裡 |
| `timeout_secs` | `30` | 單次 HTTP 請求逾時（含連線 + 讀 body） |
| `max_retries` | `0` | 逾時後重試次數。預設 0：LLM 失敗直接退回 Pending，不重試（降級路徑本來就安全） |
| `max_concurrent` | `24` | 同時進行的 LLM 推論上限（bounded Semaphore，CLAUDE.md §6）。這個數字是對實際部署跑過 benchmark matrix 才校準出來的，換一個部署環境要重新測，不要照抄 |
| `max_tokens` | `512` | LLM 回應的 token 上限 |
| `temperature` | `0.0` | 0.0 = 確定性輸出，適合判斷任務 |
| `enable_reasoning` | `false` | 是否允許模型展開推理過程。`false` 時 `ai-gateway` 會在請求加 `chat_template_kwargs.enable_thinking=false`，關閉 chain-of-thought（更快、省 token）。`true` 時不加這個欄位，沿用 endpoint 預設。這是呼叫端明確宣告，不是依 `task_type` 自動推導——entity resolution 的二元判斷輸入已結構化，預設關閉 |

### Admission 優先權（不走 config）

`priority` **不是** `[auto_approval]` 的設定欄位。它代表這個呼叫端在架構
裡的角色，硬編在組裝點。實作在 `crates/ai-gateway/src/admission.rs` 的
`AdmissionController`：P0 走 `try_admit_p0`（立刻成功或立刻失敗），P1–P4
走 `admit`（通過壓力判斷後才等 shared semaphore）。

| 組裝點 | 值 | 理由 |
|---|---|---|
| `core-api::assemble_auto_approval` | `Priority::P0` | `POST /entities/{id}/resolve` 是使用者在等的同步 HTTP；P0 走獨立保留名額，拿不到立刻失敗、不排隊 |
| `stix-worker::main` | `Priority::P3` | 背景 enrichment，走 P1–P4 共用佇列，可被資源壓力擋下 |

`OpenAiCompatibleLlmProviderConfig` 的容量欄位也不走 `[auto_approval]` TOML：

| 欄位 | 這輪的值 | 意義 |
|---|---|---|
| `p0_reserved_capacity` | 硬編 `2` | P0 同時進行上限。沒有壓測數據，2 是保守起點 |
| `shared_capacity` | `auto_approval.llm.max_concurrent` | P1–P4 共用名額，沿用既有並發上限以免縮水 |

資源壓力訊號生產組裝注入 `ObservedPressure`（近期延遲 P95、429／逾時／5xx
比例、admission 排隊人數）。門檻在 `[ai_gateway.pressure]`，**推測值、未做
容量測試**。P0 刻意不看壓力。`StaticPressure` 仍給測試用。AutoApproval 帳戶
固定 `AiAccount::System`，不扣 collection 的 `daily_ai_budget`。
被拒時 LLM 呼叫回 `AiGatewayError::Transient`（admission／HTTP）或
`QuotaExceeded`／`QuotaUnavailable`（額度；AutoApproval 走 System 所以不會
碰到），評估器收斂成 `Pending`，不會擋住 ingestion。

### 門檻自洽檢查

啟動時 `core-api` 呼叫 `AutoApprovalSection::thresholds_are_sane()`
（即 `auto_confirm_score >= llm_review_score`）：

- **不自洽**：記 `tracing::error!` 並強制停用自動核准（`effectively_enabled = false`），
  候選全部維持 Pending，不讓錯誤設定靜默生效。
  錯誤訊息原文：`auto_approval.enabled=true 但門檻不自洽（auto_confirm_score 應該 >= llm_review_score），已強制停用自動核准，所有候選維持 Pending`
- **自洽且啟用**：記 `tracing::warn!`，訊息帶 `auto_confirm_score`、`llm_review_score`、
  `llm_enabled` 欄位，提醒門檻未驗證。
  啟動警告原文：`AI 輔助自動核准已啟用（ADR-012）。門檻未經真實 OSINT 語料驗證，見 docs/adr/ADR-012-ai-assisted-auto-approval.md。建議上線初期定期抽查 merge_history WHERE auto_approval_audit IS NOT NULL`

## ⚠️ 門檻未經真實語料驗證

> **`auto_confirm_score = 0.95` 與 `llm_review_score = 0.70` 是根據現有分數分布的推論，
> 不是用真實 OSINT Entity pair 實測過的數字。**

這與 `docs/developer/deduplicator.md` 的 `similarity_threshold = 0.90` 是同一類問題，
但本功能的風險更高——誤判是破壞性的：**自動 merge 會立刻改寫資料**，
不像 deduplicator 的「標記重複」是可查看後再決定的標記。

在拿真實資料驗證 false positive rate 之前，**不建議在生產環境把 `enabled = true`**。

此外，不同 resolver 方法的分數尺度不可直接比較：`semantic_similarity` 的 0.70
跟 `alias` 的 0.70 可靠度不一定相同，全域門檻把兩者一視同仁。未來可能需要
per-method 門檻（ADR-012 Consequences 已記錄這個風險）。

## 啟用方式

最小設定（只開高信心路徑，不打 LLM）：

```toml
[auto_approval]
enabled = true
# auto_confirm_score = 0.95  # 預設值，目前只有 exact_identifier 能達到
```

完整設定（含 LLM 中間帶審查）：

```toml
[auto_approval]
enabled = true
auto_confirm_score = 0.95
llm_review_score = 0.70
max_auto_merges_per_resolve = 3

[auto_approval.llm]
enabled = true
base_url = "http://ai-inference:8000/v1"
model = "qwen-primary"
timeout_secs = 30
max_retries = 0
max_concurrent = 24
max_tokens = 512
temperature = 0.0
enable_reasoning = false
```

完全關閉（恢復 ADR-012 之前行為）：

```toml
[auto_approval]
enabled = false
```

## 監控與稽核

### 稽核日誌

每次 `POST /api/v1/entities/{id}/resolve` 成功時，稽核 `metadata` 含：

```json
{
  "candidate_count": 3,
  "auto_merged_pairs": 1,
  "auto_merged_history_ids": ["<uuid>"]
}
```

`auto_merged_pairs = 0` 代表這次沒有觸發自動核准（可能是功能關閉，
或候選分數低於 `llm_review_score`）。

### merge_history 查詢

查所有自動 merge：

```sql
SELECT id, survivor_id, merged_id, created_at, operator, auto_approval_audit
FROM merge_history
WHERE auto_approval_audit IS NOT NULL
ORDER BY created_at DESC;
```

`operator` 欄位的值：

| 值 | 來源 |
|---|---|
| JWT subject（例如 `"alice@example.com"`） | 人工 merge（`POST /api/v1/entities/merge`） |
| `"resolver:auto_confirm"` | `POST /api/v1/entities/{id}/resolve` 觸發的自動核准 |
| `"stix_import:auto_confirm"` | 未來 STIX 匯入路徑（V0.2 Phase 4 規劃中）觸發 |

⚠️ **自動核准的 `operator` 不是 JWT subject**，在稽核查詢中要特別注意：
「誰批准了這次 merge」的答案是「系統依設定的門檻自動決定」，不是某個登入使用者。

### `auto_approval_audit` JSON schema（version 1）

```json
{
  "version": 1,
  "source": "resolver",
  "decision_path": "high_confidence",
  "best_method": "exact_identifier",
  "best_score": 0.95,
  "all_candidate_scores": [
    {"method": "exact_identifier", "score": 0.95},
    {"method": "alias", "score": 0.55}
  ],
  "thresholds_used": {
    "auto_confirm_score": 0.95,
    "llm_review_score": 0.70
  },
  "llm": null,
  "decided_at": "2026-09-17T12:00:00Z"
}
```

`decision_path` 的可能值：`"high_confidence"`（分數路徑）、`"llm_review"`（LLM 判斷路徑）。

走 LLM 路徑時 `llm` 欄位為 object：

```json
"llm": {
  "model": "qwen-primary",
  "system_prompt_hash": "<sha256-hex>",
  "user_prompt": "Survivor:\n- name: ...\n...",
  "raw_response": "{\"same_entity\": true, \"reasoning\": \"...\"}",
  "parsed_same_entity": true,
  "latency_ms": 312
}
```

高信心路徑的 `llm` 是 `null`（未呼叫 LLM）。

### Metrics

Admission Controller 已寫入 `MetricsRegistry`（`/metrics` Prometheus text）。
`MetricsRegistry` **沒有 label**，拒絕原因用獨立 counter 拆開，不是在同一個
metric 上加 label：

- `osint_ai_admission_p0_available`（gauge）——P0 剩餘保留名額
- `osint_ai_admission_shared_available`（gauge）——P1–P4 共用佇列剩餘名額
- `osint_ai_admission_rejected_total`（counter）——admission 被拒次數（合計）
- `osint_ai_admission_rejected_p0_busy_total`（counter）——P0 名額已滿
- `osint_ai_admission_rejected_pressure_total`（counter）——被壓力訊號擋下
- `osint_ai_quota_rejected_total`（counter）——額度拒絕（含 fail-closed）
- `osint_ai_http_429_total`／`osint_ai_http_timeout_total`／
  `osint_ai_http_5xx_total`（counter）——後端 HTTP 分類
- `osint_ai_inflight_requests`（gauge）——正在飛的請求數
- `osint_ai_pressure_state`（gauge，0–3）——Normal／Elevated／High／Critical

這些值在每次 `chat_completion` 通過（或拒絕）admission／額度時更新（gauge 走
`MetricsRegistry::set_gauge`，跟 `inc()` 的 counter 分開存放，Prometheus
輸出是 `# TYPE … gauge`）。`metrics: None` 時不記錄（測試 fixture 與未接
registry 的組裝點）。額度拒絕用 `debug!` 記（避免刷版），後端不可用才 `warn!`。

ADR-012 記錄、尚未實作的 metric：

- `auto_approval_merges_total{source, decision_path, method}`
- `auto_approval_llm_calls_total{outcome}`

自動核准合併筆數異常飆高時應觸發告警（ADR-012 建議：超過滾動平均 2 倍）。

## 出錯時的復原

自動 merge 完全沿用既有 `undo_merge`（`POST /api/v1/merge-history/{id}/undo`）：

1. 從稽核查詢找到問題的 `merge_history_id`
2. 呼叫 undo：

```bash
curl -s -X POST http://127.0.0.1:18080/api/v1/merge-history/<id>/undo \
  -H "Authorization: Bearer $TOKEN"
```

沒有另外為自動核准設計的復原機制。既有 `undo_merge` 的限制同樣適用（見 `docs/developer/merge.md`）：
自迴圈的 relationship evidence 無法復原；survivor 之後又被 merge 掉時要先 undo 那一次。

注意：**復原的前提是有人發現問題**。建議上線初期定期人工抽查
`merge_history WHERE auto_approval_audit IS NOT NULL`，核對判斷品質。

## 已知限制

1. **只有 `exact_identifier` 能觸發高信心路徑（預設門檻 0.95）。**
   `resolve_entity` 自己掃描、**而且在預設白名單內**的五個方法分數上限是 0.55（`alias`）。
   （M-c 的 `reference_list` 分數是 0.80，但預設不在白名單內，不參與評估。）
   `exact_identifier` 不在 `resolve_entity` 的掃描鏈裡——它是寫入衝突副產品，
   由 entity-worker 在 `put_entity_identifier` 撞到 UNIQUE 時寫入。
   因此 `resolve_entity` 呼叫之後，handler 會額外撈這個 Entity 全部 Pending 候選
   （包含之前由 entity-worker 寫入的 `exact_identifier` 候選），才有機會觸發高信心路徑。
   這是刻意設計，測試 `resolve_auto_confirms_preseeded_exact_identifier` 驗證了這個行為。

2. **`graph_context` 候選不進自動核准。**
   `graph_context` 走獨立的 `GraphContextResolver`，不在 `resolve_entity` 的聚合鏈裡，
   其 score 範圍（Jaccard × 0.7，多落在 0.35 上下）也低於 `llm_review_score`，
   V0.2 現階段不納入。

3. **跨 `entity_type` 候選一律不評估。**
   `normalized_name` 的候選多為跨 type（score = 0.40），在 `evaluate_pair` 讀到
   Entity 後若 type 不同立刻回 Pending（`execute_merge` 本身也會以 `TypeMismatch` 擋住）。

4. **LLM 格式假設未對真實 vLLM／llama.cpp 實測。**
   請求組裝與回應解析依 OpenAI Chat Completions 公開格式；若真實 serving 路徑
   回的是多段 `content` 陣列或其他變體，會被當成 `AiGatewayError::InvalidResponse`
   並退回 Pending（不會出錯、但 LLM 永遠幫不上忙）。
   詳見 `crates/ai-gateway/src/openai.rs` 的模組說明。

5. **`max_auto_merges_per_resolve` 不是全域速率限制。**
   它限制的是單次 `POST /entities/{id}/resolve` 呼叫的自動 merge 數量上限，
   不是「系統每分鐘最多自動 merge 多少筆」。高頻率呼叫時仍可能產生大量自動 merge。

6. **門檻數字未驗證（見上方警告）。**
   `auto_confirm_score = 0.95` 與 `llm_review_score = 0.70` 均為推論值。

## 相關文件

- `docs/adr/ADR-012-ai-assisted-auto-approval.md`（設計決策、例外理由、完整風險評估）
- `docs/developer/merge.md`（`execute_merge`／`undo_merge` 的完整說明）
- `docs/developer/resolver.md`（五個掃描方法、`reference_list`、`exact_identifier` 衝突 helper）
- `docs/developer/schema-v0.2.md`（migration 0012、`auto_approval_audit` 欄位）
- `docs/developer/storage-adapters.md`（`update_pending_resolution_candidates_for_pair`、`upsert_resolution_candidate`）
- `docs/adr/ADR-018-multi-stage-entity-resolution.md`（Q7：`eligible_methods` 白名單）
- `docs/architecture/LOCAL_AI.md`（本地 AI runtime 契約，不綁定特定模型/量化/runtime）
