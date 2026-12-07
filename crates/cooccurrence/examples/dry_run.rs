//! 用真實資料乾跑 M2 規則（只統計、不寫入）。
//!
//! 輸入是 JSON Lines（stdin），每行一份文件：
//! `{"document_id": "...", "chunks": [{"id","seq","start_char","end_char","strategy","strategy_version"}],
//!   "mentions": [{"entity_id","offset"}]}`
//! 由唯讀 SQL 匯出（見 docs/developer/cooccurrence.md「乾跑」）。輸出彙總統計到 stdout。
//!
//! ```bash
//! <匯出指令> | cargo run --release -p cooccurrence --example dry_run -- [--k 50]
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::io::BufRead;

use chrono::Utc;
use cooccurrence::{MapperConfig, MappingInputs, Mention, map_document};
use storage_core::{DocumentChunk, EntityPair};
use uuid::Uuid;

fn main() {
    let mut k = cooccurrence::DEFAULT_MAX_ENTITIES_PER_CHUNK;
    let args: Vec<String> = std::env::args().collect();
    if let Some(i) = args.iter().position(|a| a == "--k") {
        k = args[i + 1].parse().expect("--k 要是整數");
    }
    let config = MapperConfig {
        max_entities_per_chunk: k,
    };
    let now = Utc::now();
    let (mut docs, mut chunk_entities, mut skipped, mut unmapped, mut excluded) = (0, 0, 0, 0, 0);
    let mut pair_docs: BTreeMap<EntityPair, u32> = BTreeMap::new();
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("讀 stdin");
        if line.trim().is_empty() {
            continue;
        }
        let v: serde_json::Value = serde_json::from_str(&line).expect("每行要是 JSON");
        let document_id: Uuid = v["document_id"].as_str().unwrap().parse().unwrap();
        let chunks: Vec<DocumentChunk> = v["chunks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| DocumentChunk {
                id: c["id"].as_str().unwrap().parse().unwrap(),
                document_id,
                seq: c["seq"].as_u64().unwrap() as u32,
                start_char: c["start_char"].as_u64().unwrap() as u32,
                end_char: c["end_char"].as_u64().unwrap() as u32,
                text: String::new(),
                header: None,
                token_count: 0,
                strategy: c["strategy"].as_str().unwrap().into(),
                strategy_version: c["strategy_version"].as_u64().unwrap() as u32,
                simhash: None,
                group_id: None,
                created_at: now,
            })
            .collect();
        let mentions: Vec<Mention> = v["mentions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| Mention {
                entity_id: m["entity_id"].as_str().unwrap().parse().unwrap(),
                offset: m["offset"].as_u64().unwrap() as u32,
            })
            .collect();
        let (mapping, report) = map_document(
            &MappingInputs {
                document_id,
                chunks: &chunks,
                mentions: &mentions,
                extractor_version: String::new(),
                mapped_at: now,
            },
            config,
        );
        docs += 1;
        chunk_entities += mapping.entities.len();
        skipped += mapping.state.skipped_chunks;
        unmapped += report.unmapped_mentions;
        excluded += report.excluded_same_offset;
        for p in &mapping.pairs {
            *pair_docs.entry(*p).or_default() += 1;
        }
    }
    let mut degree: BTreeMap<Uuid, BTreeSet<Uuid>> = BTreeMap::new();
    for p in pair_docs.keys() {
        degree.entry(p.a()).or_default().insert(p.b());
        degree.entry(p.b()).or_default().insert(p.a());
    }
    let max_degree = degree.values().map(BTreeSet::len).max().unwrap_or(0);
    let multi_doc = pair_docs.values().filter(|&&c| c >= 2).count();
    println!("文件 {docs}");
    println!("chunk_entities {chunk_entities}");
    println!(
        "相異配對 {}（document_count≥2 的 {multi_doc}）",
        pair_docs.len()
    );
    println!("最大 degree {max_degree}");
    println!("超過 K={k} 跳過的段落 {skipped}");
    println!("未落在段落的出現 {unmapped}");
    println!("同 offset 排除（計次）{excluded}");
}
