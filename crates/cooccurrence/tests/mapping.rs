//! D9 M2 對應規則：每條規則一個測試（見 crate 文件）。

use std::collections::BTreeSet;

use chrono::{TimeZone, Utc};
use cooccurrence::{
    MAPPER_VERSION, MapperConfig, MappingInputs, Mention, chunk_ids_hash, map_document,
};
use storage_core::{DocumentChunk, EntityPair, chunk_id, validate_mapping};
use uuid::Uuid;

fn chunks(doc: Uuid, ranges: &[(u32, u32)]) -> Vec<DocumentChunk> {
    ranges
        .iter()
        .enumerate()
        .map(|(seq, &(start, end))| {
            let seq = u32::try_from(seq).expect("小");
            DocumentChunk {
                id: chunk_id(doc, "fixed", 1, seq),
                document_id: doc,
                seq,
                start_char: start,
                end_char: end,
                text: "x".repeat((end - start) as usize),
                header: None,
                token_count: 1,
                strategy: "fixed".into(),
                strategy_version: 1,
                simhash: None,
                group_id: None,
                created_at: Utc.with_ymd_and_hms(2026, 12, 7, 0, 0, 0).unwrap(),
            }
        })
        .collect()
}

fn m(entity_id: Uuid, offset: u32) -> Mention {
    Mention { entity_id, offset }
}

fn run(
    doc: Uuid,
    cs: &[DocumentChunk],
    ms: &[Mention],
    k: usize,
) -> (storage_core::DocumentMapping, cooccurrence::MappingReport) {
    let (mapping, report) = map_document(
        &MappingInputs {
            document_id: doc,
            chunks: cs,
            mentions: ms,
            extractor_version: "2".into(),
            mapped_at: Utc.with_ymd_and_hms(2026, 12, 7, 1, 0, 0).unwrap(),
        },
        MapperConfig {
            max_entities_per_chunk: k,
        },
    );
    validate_mapping(&mapping).expect("輸出必須通過 storage 的檢查");
    (mapping, report)
}

fn ids(n: usize) -> Vec<Uuid> {
    (0..n).map(|_| Uuid::now_v7()).collect()
}

/// 規則 1：左閉右開；重疊區兩段都算；段外的出現計入 unmapped。
#[test]
fn mentions_map_to_half_open_ranges_and_overlap_counts_in_both() {
    let doc = Uuid::now_v7();
    let e = ids(3);
    let cs = chunks(doc, &[(0, 100), (80, 180)]);
    let ms = [m(e[0], 0), m(e[1], 90), m(e[2], 100), m(e[0], 500)];
    let (mapping, report) = run(doc, &cs, &ms, 50);

    let in_chunk = |seq: usize| -> BTreeSet<Uuid> {
        mapping
            .entities
            .iter()
            .filter(|ce| ce.chunk_id == cs[seq].id)
            .map(|ce| ce.entity_id)
            .collect()
    };
    assert_eq!(
        in_chunk(0),
        [e[0], e[1]].into(),
        "offset 100 不屬於 [0,100)"
    );
    assert_eq!(in_chunk(1), [e[1], e[2]].into(), "90 在重疊區，兩段都算");
    assert_eq!(report.unmapped_mentions, 1, "offset 500 不在任何段落");
    let e0 = mapping
        .entities
        .iter()
        .find(|ce| ce.entity_id == e[0])
        .unwrap();
    assert_eq!(
        (e0.mention_count, e0.first_char),
        (1, 0),
        "段外那次不算進 mention_count"
    );
}

/// 規則 2：同 offset（URL 與從它抽出的網域）不配對；各自與第三者照常配對。
#[test]
fn same_offset_entities_do_not_pair_but_pair_with_others() {
    let doc = Uuid::now_v7();
    let [url, domain, cve] = ids(3).try_into().unwrap();
    let cs = chunks(doc, &[(0, 300)]);
    let ms = [m(url, 10), m(domain, 10), m(cve, 50)];
    let (mapping, report) = run(doc, &cs, &ms, 50);
    let expected: BTreeSet<EntityPair> = [
        EntityPair::new(url, cve).unwrap(),
        EntityPair::new(domain, cve).unwrap(),
    ]
    .into();
    assert_eq!(mapping.pairs, expected);
    assert_eq!(report.excluded_same_offset, 1);
}

/// 規則 2 的邊界：同 offset 只在「本段」判斷。網域在另一段單獨出現、URL 不在那段 → 那段本來就沒有這一對；
/// 但若兩者在某段 offset 不同（真的各自被提到），那段照常配對。
#[test]
fn same_offset_rule_is_per_chunk() {
    let doc = Uuid::now_v7();
    let [url, domain] = ids(2).try_into().unwrap();
    let cs = chunks(doc, &[(0, 100), (100, 200)]);
    // 第 1 段：URL 與網域同 offset（衍生）；第 2 段：兩者在不同位置各被提到一次。
    let ms = [m(url, 10), m(domain, 10), m(url, 120), m(domain, 150)];
    let (mapping, report) = run(doc, &cs, &ms, 50);
    assert_eq!(
        mapping.pairs,
        [EntityPair::new(url, domain).unwrap()].into(),
        "第 2 段是真共現"
    );
    assert_eq!(report.excluded_same_offset, 1, "只有第 1 段被排除");
}

/// 規則 3：超過 K 整段不配對，但 chunk_entities 照寫、計入 skipped_chunks。
#[test]
fn chunk_over_k_entities_is_skipped_for_pairs_only() {
    let doc = Uuid::now_v7();
    let e = ids(5);
    let cs = chunks(doc, &[(0, 100), (100, 200)]);
    let mut ms: Vec<Mention> = (0..4).map(|i| m(e[i], i as u32 * 10)).collect(); // 第 1 段 4 個
    ms.push(m(e[0], 110));
    ms.push(m(e[4], 120)); // 第 2 段 2 個
    let (mapping, _) = run(doc, &cs, &ms, 3);
    assert_eq!(mapping.state.skipped_chunks, 1);
    assert_eq!(
        mapping.pairs,
        [EntityPair::new(e[0], e[4]).unwrap()].into(),
        "只有第 2 段的配對"
    );
    assert_eq!(
        mapping
            .entities
            .iter()
            .filter(|ce| ce.chunk_id == cs[0].id)
            .count(),
        4,
        "跳過的段落仍要寫 chunk_entities（段落→實體檢索用）"
    );
    // 剛好等於 K 不跳過。
    let (at_k, _) = run(doc, &cs, &ms, 4);
    assert_eq!(at_k.state.skipped_chunks, 0);
}

/// 規則 4：同一對在多段出現，文件只貢獻一次；mention_count 是段內次數。
#[test]
fn pair_in_many_chunks_counts_once_per_document() {
    let doc = Uuid::now_v7();
    let [a, b] = ids(2).try_into().unwrap();
    let cs = chunks(doc, &[(0, 100), (80, 180), (180, 280)]);
    let ms = [m(a, 5), m(a, 6), m(b, 90), m(a, 190), m(b, 200)];
    let (mapping, _) = run(doc, &cs, &ms, 50);
    assert_eq!(mapping.pairs.len(), 1);
    let a_first = mapping
        .entities
        .iter()
        .find(|ce| ce.chunk_id == cs[0].id && ce.entity_id == a)
        .unwrap();
    assert_eq!(a_first.mention_count, 2);
    assert_eq!(a_first.first_char, 5);
}

/// 規則 5 與決定性：同一實體多次出現不自環；同輸入（不同順序）輸出相同；pair 恆 a<b。
#[test]
fn deterministic_no_self_loop_and_ordered_pairs() {
    let doc = Uuid::now_v7();
    let e = ids(6);
    let cs = chunks(doc, &[(0, 1000)]);
    let mut ms: Vec<Mention> = e
        .iter()
        .enumerate()
        .flat_map(|(i, &id)| [m(id, i as u32 * 7), m(id, 500 + i as u32)])
        .collect();
    let (first, _) = run(doc, &cs, &ms, 50);
    ms.reverse();
    let (second, _) = run(doc, &cs, &ms, 50);
    assert_eq!(first, second, "輸入順序不影響輸出");
    assert_eq!(first.pairs.len(), 6 * 5 / 2);
    assert!(first.pairs.iter().all(|p| p.a() < p.b()));
}

/// 空段落、空出現：空對應（交給 storage 會撤掉舊貢獻）；state 帶版本。
#[test]
fn empty_inputs_give_empty_mapping_with_state() {
    let doc = Uuid::now_v7();
    let (mapping, report) = run(doc, &[], &[m(Uuid::now_v7(), 3)], 50);
    assert!(mapping.entities.is_empty() && mapping.pairs.is_empty());
    assert_eq!(report.unmapped_mentions, 1);
    assert_eq!(mapping.state.mapper_version, MAPPER_VERSION);
    assert_eq!(mapping.state.chunk_ids_hash, chunk_ids_hash(&[]));
}

/// 段落 id 一換（重切）hash 就變；同一批段落 hash 不變。
#[test]
fn chunk_ids_hash_tracks_rechunking() {
    let doc = Uuid::now_v7();
    let a = chunks(doc, &[(0, 100), (100, 200)]);
    let b = chunks(doc, &[(0, 100), (100, 200)]);
    assert_eq!(chunk_ids_hash(&a), chunk_ids_hash(&b));
    let mut c = a.clone();
    c[1].id = chunk_id(doc, "fixed", 2, 1);
    assert_ne!(chunk_ids_hash(&a), chunk_ids_hash(&c));
    assert_eq!(chunk_ids_hash(&a).len(), 64);
}
