# Entity Merge（`crates/merge`）

對應內部規格 V0.2 §7（Entity Merge）與 Acceptance C（可 undo、不遺失歷史 evidence）。

```text
crates/merge    函式庫；HTTP 入口在 osint-api
```

這個 crate **執行**一次已經決定的 merge，**不產生候選**——候選是 `crates/resolver` 的事。呼叫端把 survivor／merged 兩個 Entity id 丟進來，這裡在一筆交易裡改寫參照、處理 relationship UNIQUE 撞號、標記 `entities.merged_into`、寫 `MergeHistory`。

## `MergeService`

```text
MergeService<S: TransactionalStore>
  new(store, producer: Option<Arc<EventProducer>>)
  execute_merge(survivor_id, merged_id, reason, operator) -> Result<MergeHistory, MergeError>
  execute_merge_with_audit(survivor_id, merged_id, reason, operator, audit) -> Result<MergeHistory, MergeError>
  execute_merge_for_candidate(candidate_id, survivor_id, merged_id, reason, operator) -> Result<MergeHistory, MergeError>
  undo_merge(merge_history_id) -> Result<(), MergeError>
```

`execute_merge_for_candidate`（ADR-018 M-a）是 `POST /resolution-candidates/{id}/approve`
的入口：在**同一筆交易**裡先把那筆候選 compare-and-set `pending → confirmed`，再做 merge。
CAS 失敗（已被別人核准／駁回，或 id 不存在）回 `MergeError::CandidateNotPending`（API 409），
整筆回滾；merge 失敗則候選維持 pending。

`execute_merge` 是人工 merge 的入口（`audit = None`），內部轉呼叫 `execute_merge_with_audit`。
`execute_merge_with_audit` 是 ADR-012 自動核准的入口，`audit` 帶 `auto_approval_audit` JSON。
兩條路徑的 merge 邏輯完全相同，差別只在 `merge_history.auto_approval_audit` 是否為 `NULL`。

用具體型別參數，不包 `Arc<dyn TransactionalStore>`：`TransactionalStore::begin` 已經回 `Box<dyn Transaction>`，再包一層 dyn 沒有 object-safety 收益。

## HTTP API

`osint-api` 用同一份 `PostgresCanonicalStore` 組 `MergeService`，放進
`AppState.merge: Option<SharedMergeService>`（`Arc<MergeService<PostgresCanonicalStore>>`，
理由同 `SharedJobService`：泛型服務吃不了 `dyn RelationalStore`）。沒接 Postgres 時是
`None`，對應 handler 回 503。掛在：

| 方法 | 路徑 | 角色 | 成功碼 |
|---|---|---|---|
| POST | `/api/v1/entities/merge` | operator | 200（`MergeHistory`） |
| POST | `/api/v1/merge-history/{id}/undo` | operator | 204 |
| GET | `/api/v1/entities/{id}/merge-history` | viewer | 200 |
| POST | `/api/v1/resolution-candidates/{id}/approve` | operator | 200（`{candidate, merge_history}`） |

`reason` 空白回 400。型別不同回 400，已經被併掉／重複 undo 回 409。
成功與失敗都寫稽核（`entity.merge`／`merge.undo`）。
請求／回應形狀見 `docs/developer/api-skeleton.md`。

## 交易邊界

前置檢查（存在、不是自己、型別相同、兩端都還沒被併掉）在**交易外**做，少開一筆空交易。通過後：

```text
tx = store.begin()
db = tx.store()
…改寫…
tx.commit()
```

任何一步 `Err` 都讓 `Transaction` drop 回滾（sqlx 保證）。狀態只剩「全在」或「全不在」，不會留下 `merged_into` 已寫、參照還沒改的半成品。

`undo_merge` 同一套：檢查 `MergeHistory` 存在、尚未 undo、survivor 之後沒有再被併掉，然後開交易逆序還原。

`tx.commit()` **成功之後**才發 `relationship.changed`（payload 與 partition key
見 `docs/developer/events.md`）。交易內組好事件內容（含 absorber 合併後的
完整列、repoint 後的完整列），不在 commit 後再查一次。`producer` 為 `None`
時整段跳過。發送失敗只記 error，不讓 merge／undo 本身失敗——canonical store
已經改完，重跑 `execute_merge` 會被 `AlreadyMerged` 擋住。

## merge 與 resolution candidate 的同步（ADR-018 M-a）

`execute_in_tx` 在寫完 `merged_into` 之後、**同一筆交易內**呼叫
`update_pending_resolution_candidates_for_pair(survivor, merged, status)`：

| merge 來源 | 這一對的 pending 候選（所有 method） |
|---|---|
| 人工（`audit = None`：`POST /entities/merge`、approve） | → `confirmed` |
| 自動核准（`audit` 非 `None`） | → `auto_confirmed` |

- 已處理（confirmed／rejected／auto_confirmed）的列不動。
- merge 失敗整筆回滾，候選維持 pending。
- 自動核准以前是 merge commit 之後在交易外逐筆補寫 `AutoConfirmed`（失敗只記 error）；
  現在併進同一筆交易，那段補寫已移除。

**loser 與其他 Entity 之間的 pending 候選：刻意保留 pending，不自動 reject。**
理由：(1) 那些候選的「另一端」沒有被審過，自動 reject 等於替人做了一個沒人看過的
否定判斷，而且 `rejected` 會被之後的 upsert 永久保護（重跑不會再打開）；
(2) merge 可以 undo，undo 後 loser 恢復獨立，那些候選仍然有效；
(3) 它們在全域待審佇列（`GET /resolution-candidates?status=pending`）裡看得到。
代價：佇列裡會有一端已 `merged_into` 的候選。核准這種候選會被 merge 的前置檢查擋下
（`AlreadyMerged` → 409），審核者要改審 survivor 那一對或直接 reject。
沒有自動把這些候選「轉指」到 survivor——那需要改寫 `(a,b,method)` 自然鍵，
可能撞上 survivor 既有的同 method 候選，留到有需求時再設計。

## 自動核准 merge 與人工 merge 的差異

兩者的資料改寫邏輯完全一樣（都走 `execute_merge_with_audit`），差別在以下三點：

| 面向 | 人工 merge | 自動核准 merge（ADR-012） |
|---|---|---|
| 入口 | `POST /api/v1/entities/merge` | `POST /api/v1/entities/{id}/resolve` 後自動觸發 |
| `merge_history.operator` | JWT subject（例如 `"alice@example.com"`） | `"resolver:auto_confirm"`（或 `"stix_import:auto_confirm"`） |
| `merge_history.auto_approval_audit` | `NULL` | 非 `NULL`：含決策路徑、分數、門檻快照、LLM 記錄 |

`operator` 不是 JWT subject 代表：查「這次 merge 是誰決定的」時，
答案是「系統依 `auto_approval.auto_confirm_score`／`llm_review_score` 自動判定」。
稽核查詢 `WHERE operator = 'resolver:auto_confirm'` 可列出所有自動核准 merge。

自動核准的 merge 完全支援 `undo_merge`（`POST /api/v1/merge-history/{id}/undo`）——
沒有為它另做一套復原機制。

完整操作指南見 `docs/developer/auto-approval.md`。

## `execute_merge` 做什麼

1. 收集 merged Entity 的 relationship／alias／identifier／extraction，以及 survivor 的 relationship（用來判斷撞號）。
2. [`classify_relationships`](#碰撞分類) 把 merged 的 relationship 分成三桶。
3. **self_loop**：刪 relationship（evidence 被 `ON DELETE CASCADE` 一起刪）。
4. **collision**：把 absorbed 的 evidence 搬到 absorber，加總 `evidence_count`、取 `confidence` 較大者、擴時間窗，刪 absorbed。
5. **safe_repoint**：把等於 merged id 的那一端改成 survivor。
6. alias／identifier／extraction 的 `entity_id` 改成 survivor。
7. `merged.merged_into = Some(survivor_id)`（**不刪** merged 那一列）。
7a. 這一對的 pending resolution candidate 結案（見上節）。
8. 寫 `MergeHistory`（含 `repointed_references` 與 `merged_relationships`）。
   人工 merge 的 `auto_approval_audit` 是 `NULL`；自動核准 merge（ADR-012）的欄位
   包含決策路徑、分數、門檻快照，以及 LLM 路徑的完整 prompt 與回應。

## 碰撞分類

`classify_relationships(merged_rels, survivor_rels, merged_id, survivor_id)` 是純函式。

對 merged 的每一條 relationship：

1. 把等於 `merged_id` 的端點換成 `survivor_id`（兩端都可能是）。
2. 新的兩端相等 → **self_loop**（merged 與 survivor 之間原本的直接邊，或兩端都是 merged）。
3. survivor 已經有同一組 `(relationship_type, new_source, new_target)` → **collision**。
4. 否則 → **safe_repoint**。

方向算在 UNIQUE 裡：`A --Owns--> B` 與 `B --Owns--> A` 不會互相吸收。三桶互斥，合起來就是 `merged_rels` 的全部。

## `undo_merge` 做什麼

`repointed_references` 與 `merged_relationships` 都**逆序**還原：連續 merge 可能改寫同一列兩次，後面的先還原才對（見 `RepointedReference` 的說明）。

- 依 `table`／`column` 把 `previous_value` 寫回去。用得到的 get 方法：`get_relationship`、`get_entity_alias`、`get_entity_identifier`、`get_entity_extraction`。找不到列回 `MergeError::ReferenceMissing`，不靜默跳過。
- 碰撞：`put_relationship(absorbed_snapshot)` 重建被刪的邊，evidence 搬回去，absorber 的聚合欄位還原成 `absorber_pre_merge`。
- 自迴圈：只重建 relationship 本身。
- `merged_into` 清回 `None`；`undone_at` 設成現在。歷史列**不刪**。

## 已知限制

### 自迴圈的 evidence 無法復原

merged 與 survivor 之間原本的直接關聯，repoint 後兩端會變成同一個 Entity，語意無效，直接刪除。`relationship_evidence` 有 `ON DELETE CASCADE`，undo 只能重建 relationship 列，evidence 回不來。這是 schema 限制，記在 `MergedRelationship` 的 doc comment；undo 時會 `warn` 一行。

### 收集上限是 100，不是 1000

`RelationalStore` 的 `list_*` 契約與兩個 adapter 的 `clamp_limit` 都把 `limit` 夾在 1..=100。傳 1000 會被靜默截成 100，呼叫端還以為收齊了。

`MERGE_REF_CAP` 因此對齊實際能拿到的上限（100）。回傳筆數達到上限就中止並回 `MergeError::CollectionTruncated`，同時 `warn`。剛好 100 筆與「還有更多」分不出來——對 merge 來說漏收會讓圖接錯且不報錯，所以寧可誤殺，不要半改。

這不是效能上限（resolver 的 50／100 那種「漏比只影響排名」）；這裡漏收直接影響資料正確性。真的需要超過 100 條邊的 Entity merge，要先改 storage 契約，不要在 merge crate 假裝 1000 有用。

### undo 不還原候選狀態

merge 時結案的 resolution candidate（confirmed／auto_confirmed）在 `undo_merge` 後**維持原狀**，
不會回到 pending。`MergeHistory` 沒有記錄改了哪些候選，要還原得先擴充它（ADR-018 M-a 未做）。
undo 之後若要重新審這一對，目前只能看 `merge_history` 判斷。

### identifier 的 UNIQUE 不在 merge 路徑處理

`(namespace, normalized_value)` 全域唯一，兩個 Entity 不可能同時持有同一個識別碼——第二次寫入在 entity-worker 就會變成 resolution candidate。所以 merge 搬 identifier 時不該撞號。若真的撞了，`put_entity_identifier` 回 `StorageError::Conflict`，整筆交易回滾。

## 錯誤

| 變體 | 何時 |
|---|---|
| `EntityNotFound` | survivor／merged 任一不存在 |
| `SelfMerge` | 兩端同一個 id |
| `TypeMismatch` | `entity_type` 不同 |
| `AlreadyMerged` | 任一端 `merged_into` 已有值 |
| `HistoryNotFound` | undo 找不到那筆歷史 |
| `AlreadyUndone` | 重複 undo |
| `SurvivorLaterMerged` | survivor 之後又被併進別人，要先 undo 那一次 |
| `CollectionTruncated` | 某個 `list_*` 達到 100 筆 |
| `ReferenceMissing`／`UnknownReferenceTable`／`UnknownReferenceColumn` | undo 時歷史與資料庫對不上 |
| `MissingAbsorberSnapshot` | 碰撞紀錄缺少還原快照 |
| `CandidateNotPending` | `execute_merge_for_candidate` 的候選已非 pending 或不存在（API 409） |
| `Storage` | 底層 storage 錯誤（含 Conflict） |

## 測試

```bash
cargo test -p merge
```

`tests/sqlite.rs` 不接 Kafka（`producer = None`），只驗 merge／undo 的資料改寫，
以及 ADR-018 M-a 的候選同步（人工 → confirmed、自動 → auto_confirmed、已處理不動、
loser 的其他候選保留 pending、merge 失敗候選維持 pending、approve 的 CAS 失敗整筆回滾）。
`tests/events.rs` 對本機 Redpanda 真跑：safe_repoint 發 `"upserted"`、自迴圈
execute 發 `"deleted"`、undo 發 `"upserted"`。EventConsumer 不暴露 Kafka
message key，partition key 以 `correlation_id == relationship_id` 間接驗證。
