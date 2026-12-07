//! 語意切段（ADR-016 D6，階段 5 M3-4）。
//!
//! 依實驗 5-2g 的做法：斷句 → 每句一個向量 → 相鄰句 cosine 低於全文第 P 百分位處視為主題轉換
//! → 依 `target_tokens` 上限貪婪打包（主題轉換點一定切、到上限也切）→ 512 保護。
//!
//! # 兩階段，chunker 本身不做 I/O
//!
//! 1. [`Chunker::semantic_units`]：回傳句單位（過長單句已在 token 邊界硬切）。呼叫端把每個單位的
//!    文字送去算向量（e5、`passage: ` 前綴，與段落向量同一個模型）。
//! 2. [`Chunker::chunk_semantic`]：傳回同一組單位的向量與百分位數，得到段落。
//!
//! 第 2 步會用同一份文件重算單位並比對數量，向量數與單位數不符就回錯——避免呼叫端拿舊的單位清單
//! 配新的文件，靜默錯位。
//!
//! # 與 `fixed` 的差異
//!
//! - **段落之間不重疊**：切點是主題轉換處，不需要靠重疊補上下文；重疊會讓同一句在兩段都出現，
//!   削弱「一段一個主題」。這是設計選擇，評估分數決定它是否成立。
//! - 少於 3 個單位的文件無法算百分位，整份照 `target_tokens` 打包（等同無重疊的 fixed）。

use chrono::{DateTime, Utc};
use core_model::Document;
use storage_core::{DocumentChunk, chunk_id, chunk_source_text, truncate_on_char_boundary};

use crate::sentence::{Span, split_sentences};
use crate::{
    ChunkOutput, Chunker, ChunkerError, Stats, Strategy, embedding_text, header_for, to_u32,
};

/// 一個可送去算向量的句單位。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemanticUnit {
    /// 在 [`chunk_source_text`] 中的字元區間。
    pub span: Span,
    /// 區間文字（原樣，含尾端空白）。送推論前呼叫端可自行 trim。
    pub text: String,
    pub tokens: u32,
}

/// 句單位與串接文字，`semantic_units` 與 `chunk_semantic` 共用。
struct Prepared {
    chars: Vec<char>,
    units: Vec<SemanticUnit>,
    truncated: bool,
    stats: Stats,
}

/// 相鄰向量 cosine（向量已 L2 正規化時等於內積；這裡不假設，照公式算）。
#[must_use]
pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let (mut dot, mut na, mut nb) = (0.0f32, 0.0f32, 0.0f32);
    for (x, y) in a.iter().zip(b) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    if na == 0.0 || nb == 0.0 {
        return 0.0;
    }
    dot / (na.sqrt() * nb.sqrt())
}

/// `values` 的第 `p` 百分位（0～100，線性內插；與 numpy 預設相同）。空陣列回 `None`。
#[must_use]
pub fn percentile(values: &[f32], p: f32) -> Option<f32> {
    if values.is_empty() {
        return None;
    }
    let mut sorted = values.to_vec();
    sorted.sort_by(f32::total_cmp);
    let rank = (p.clamp(0.0, 100.0) / 100.0) * (sorted.len() - 1) as f32;
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    let frac = rank - lo as f32;
    Some(sorted[lo] + (sorted[hi] - sorted[lo]) * frac)
}

/// 主題轉換點：`breaks[i] == true` 代表單位 `i` 與 `i+1` 之間要切。長度 = 單位數 − 1。
/// 少於 3 個單位（相鄰對少於 2）不判斷，全部 `false`。
#[must_use]
pub fn topic_breaks(vectors: &[Vec<f32>], percentile_p: f32) -> Vec<bool> {
    if vectors.len() < 2 {
        return Vec::new();
    }
    let sims: Vec<f32> = vectors.windows(2).map(|w| cosine(&w[0], &w[1])).collect();
    if sims.len() < 2 {
        return vec![false; sims.len()];
    }
    let threshold = percentile(&sims, percentile_p).unwrap_or(f32::NEG_INFINITY);
    // 用 `<=`：多個相鄰對並列最低時，百分位剛好落在最低值上，嚴格 `<` 會一個都不切
    // （測試 `semantic_cuts_at_topic_change_without_overlap` 實際踩到）。
    // 但全部相似度相同（全文同一主題）時 `<=` 會每個邊界都切，這種情況不切。
    let max = sims.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    if threshold >= max {
        return vec![false; sims.len()];
    }
    sims.iter().map(|s| *s <= threshold).collect()
}

/// 依轉換點與 token 上限貪婪打包，不重疊。回傳單位索引區間 `[first, last]`。
#[must_use]
pub fn pack_by_breaks(tokens: &[u32], breaks: &[bool], target: u32) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    if tokens.is_empty() {
        return out;
    }
    let mut first = 0;
    let mut sum = tokens[0];
    for (i, &t) in tokens.iter().enumerate().skip(1) {
        let forced = breaks.get(i - 1).copied().unwrap_or(false);
        if forced || sum + t > target {
            out.push((first, i - 1));
            first = i;
            sum = t;
        } else {
            sum += t;
        }
    }
    out.push((first, tokens.len() - 1));
    out
}

/// 段落最短 token 數。低於此值的組不單獨成段，併入鄰組（不超過 `target`）。
///
/// 依據（2026-12-07，20 篇 article 試跑 P10）：不併時 10% 段落 ≤ 30 token，抽樣全是小節標題
/// （「Market」12、「Reaction」13）與被斷句規則在縮寫處切斷的半句（「…the U.S.」）。
/// 標題的向量與前後句都不像，相似度低點會落在它兩側，於是單獨成段。
/// 50 ≈ target 300 的 1/6，高於抽樣到的所有碎片；不是依評估分數調的。
pub const MIN_CHUNK_TOKENS: u32 = 50;

/// 把過短的組併進鄰組。優先併入**後一組**（短組多半是下一節的標題），
/// 後一組放不下或沒有後一組時併入前一組；兩邊都會超過 `target` 就保留原樣。
#[must_use]
pub fn merge_short_groups(
    tokens: &[u32],
    groups: Vec<(usize, usize)>,
    target: u32,
    min: u32,
) -> Vec<(usize, usize)> {
    let sum = |(a, b): (usize, usize)| tokens[a..=b].iter().sum::<u32>();
    let mut groups = groups;
    let mut i = 0;
    while i < groups.len() {
        let size = sum(groups[i]);
        if size >= min || groups.len() == 1 {
            i += 1;
            continue;
        }
        if i + 1 < groups.len() && size + sum(groups[i + 1]) <= target {
            groups[i + 1].0 = groups[i].0;
            groups.remove(i);
            continue;
        }
        if i > 0 && sum(groups[i - 1]) + size <= target {
            groups[i - 1].1 = groups[i].1;
            groups.remove(i);
            continue;
        }
        i += 1;
    }
    groups
}

impl Chunker {
    fn prepare_semantic(&self, document: &Document) -> Result<Prepared, ChunkerError> {
        let full = chunk_source_text(document, None);
        let source = truncate_on_char_boundary(&full, self.config.max_source_bytes);
        let truncated = source.len() < full.len();
        let chars: Vec<char> = source.chars().collect();
        let mut stats = Stats::default();
        let target = self.config.target_tokens;
        let mut units = Vec::new();
        for sentence in split_sentences(&chars) {
            let pieces = {
                let text: String = chars[sentence.start..sentence.end].iter().collect();
                if self.tokenizer.count(&text)? <= target {
                    vec![sentence]
                } else {
                    self.hard_cut(&chars, sentence, target, &mut stats)?
                }
            };
            for span in pieces {
                let text: String = chars[span.start..span.end].iter().collect();
                // 純空白單位（空行）不送推論；它的字元由前後段的區間自然涵蓋不到，
                // 與 fixed 的 `spans.retain` 一樣會被丟掉。
                if text.trim().is_empty() {
                    continue;
                }
                let tokens = self.tokenizer.count(&text)?;
                units.push(SemanticUnit { span, text, tokens });
            }
        }
        Ok(Prepared {
            chars,
            units,
            truncated,
            stats,
        })
    }

    /// 第 1 階段：句單位。呼叫端對每個 `text` 算向量，依序傳給 [`Self::chunk_semantic`]。
    pub fn semantic_units(&self, document: &Document) -> Result<Vec<SemanticUnit>, ChunkerError> {
        Ok(self.prepare_semantic(document)?.units)
    }

    /// 第 2 階段：用句向量切段。`vectors` 必須與 [`Self::semantic_units`] 的回傳一一對應。
    pub fn chunk_semantic(
        &self,
        document: &Document,
        vectors: &[Vec<f32>],
        percentile_p: f32,
        created_at: DateTime<Utc>,
    ) -> Result<ChunkOutput, ChunkerError> {
        let Prepared {
            chars,
            units,
            truncated,
            mut stats,
        } = self.prepare_semantic(document)?;
        if vectors.len() != units.len() {
            return Err(ChunkerError::Invariant(format!(
                "文件 {}：句向量 {} 個，句單位 {} 個，對不上。請用同一份文件重新呼叫 semantic_units",
                document.id,
                vectors.len(),
                units.len()
            )));
        }
        let strategy = Strategy::Semantic;
        let title = document.title.as_deref().filter(|t| !t.is_empty());
        let header_text = match title {
            Some(t) => Some(self.cap_header(t)?).filter(|h| !h.is_empty()),
            None => None,
        };
        let title_end = title.map_or(0, |t| t.chars().count());

        let tokens: Vec<u32> = units.iter().map(|u| u.tokens).collect();
        let breaks = topic_breaks(vectors, percentile_p);
        let groups = merge_short_groups(
            &tokens,
            pack_by_breaks(&tokens, &breaks, self.config.target_tokens),
            self.config.target_tokens,
            MIN_CHUNK_TOKENS,
        );

        let mut guarded: Vec<Span> = Vec::with_capacity(groups.len());
        for (first, last) in groups {
            let span = Span {
                start: units[first].span.start,
                end: units[last].span.end,
            };
            let header = header_for(span, title_end, header_text.as_deref());
            let text: String = chars[span.start..span.end].iter().collect();
            if self.fits(header, &text)? {
                guarded.push(span);
                continue;
            }
            let budget = self.text_budget(header)?;
            guarded.extend(self.hard_cut(&chars, span, budget, &mut stats)?);
        }

        let mut chunks = Vec::with_capacity(guarded.len());
        for (seq, span) in guarded.into_iter().enumerate() {
            let seq =
                u32::try_from(seq).map_err(|_| ChunkerError::Invariant("段落數超過 u32".into()))?;
            let header = header_for(span, title_end, header_text.as_deref());
            let text: String = chars[span.start..span.end].iter().collect();
            let input = embedding_text(header, &text);
            let model_tokens = self.tokenizer.count_model_input(&input)?;
            if model_tokens > self.config.max_model_tokens {
                return Err(ChunkerError::Invariant(format!(
                    "文件 {} 語意第 {seq} 段硬切後仍有 {model_tokens} token（上限 {}）",
                    document.id, self.config.max_model_tokens
                )));
            }
            chunks.push(DocumentChunk {
                id: chunk_id(document.id, strategy.name(), strategy.version(), seq),
                document_id: document.id,
                seq,
                start_char: to_u32(span.start)?,
                end_char: to_u32(span.end)?,
                text,
                header: header.map(str::to_string),
                token_count: self.tokenizer.count(&input)?,
                strategy: strategy.name().to_string(),
                strategy_version: strategy.version(),
                simhash: None,
                group_id: None,
                created_at,
            });
        }
        Ok(ChunkOutput {
            strategy,
            chunks,
            truncated,
            fell_back_to_fixed: false,
            hard_cuts: stats.hard_cuts,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_matches_numpy_linear() {
        // numpy.percentile([1,2,3,4], 25) == 1.75
        assert_eq!(percentile(&[4.0, 1.0, 3.0, 2.0], 25.0), Some(1.75));
        assert_eq!(percentile(&[5.0], 10.0), Some(5.0));
        assert_eq!(percentile(&[], 10.0), None);
    }

    #[test]
    fn breaks_mark_the_low_similarity_boundary() {
        // 0,1 同主題；2,3 同主題；1→2 是轉換。
        let v = vec![
            vec![1.0, 0.0],
            vec![0.99, 0.1],
            vec![0.0, 1.0],
            vec![0.1, 0.99],
        ];
        assert_eq!(topic_breaks(&v, 10.0), vec![false, true, false]);
    }

    #[test]
    fn tied_minimum_similarities_still_break_and_uniform_never_does() {
        // 8 對：6 對 0.99、2 對 0.0。P10 落在 0.0 上，兩個低點都要切。
        let a = vec![1.0, 0.0];
        let b = vec![0.0, 1.0];
        let v = vec![
            b.clone(),
            a.clone(),
            a.clone(),
            a.clone(),
            a.clone(),
            b.clone(),
            b.clone(),
            b.clone(),
            b.clone(),
        ];
        let breaks = topic_breaks(&v, 10.0);
        assert_eq!(breaks.iter().filter(|x| **x).count(), 2, "{breaks:?}");
        assert!(breaks[0] && breaks[4]);
        // 全部同一主題：不切。
        let same = vec![a.clone(); 6];
        assert!(topic_breaks(&same, 25.0).iter().all(|x| !x));
    }

    #[test]
    fn fewer_than_three_units_never_break() {
        assert!(topic_breaks(&[vec![1.0]], 10.0).is_empty());
        assert_eq!(
            topic_breaks(&[vec![1.0, 0.0], vec![0.0, 1.0]], 10.0),
            vec![false]
        );
    }

    #[test]
    fn pack_cuts_at_breaks_and_at_target_without_overlap() {
        // 單位 token：100,100,100,100,100；第 1|2 之間是轉換；上限 250。
        let groups = pack_by_breaks(&[100; 5], &[false, true, false, false], 250);
        assert_eq!(groups, vec![(0, 1), (2, 3), (4, 4)]);
        // 不重疊、覆蓋全部。
        let mut next = 0;
        for (a, b) in &groups {
            assert_eq!(*a, next);
            next = b + 1;
        }
        assert_eq!(next, 5);
    }

    #[test]
    fn short_heading_group_merges_forward_then_backward() {
        // 組：[200] [12 標題] [150] [20 結尾]；target 300、min 50。
        let tokens = [200, 12, 150, 20];
        let groups = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let merged = merge_short_groups(&tokens, groups, 300, 50);
        // 標題併入後一組；結尾沒有後一組，併入前一組（12+150+20=182 ≤ 300）。
        assert_eq!(merged, vec![(0, 0), (1, 3)]);
    }

    #[test]
    fn short_group_stays_when_both_neighbours_are_full() {
        let tokens = [290, 20, 290];
        let merged = merge_short_groups(&tokens, vec![(0, 0), (1, 1), (2, 2)], 300, 50);
        assert_eq!(merged, vec![(0, 0), (1, 1), (2, 2)]);
        // 只有一組時不動。
        assert_eq!(
            merge_short_groups(&[10], vec![(0, 0)], 300, 50),
            vec![(0, 0)]
        );
    }

    #[test]
    fn zero_vector_cosine_is_zero_not_nan() {
        assert_eq!(cosine(&[0.0, 0.0], &[1.0, 0.0]), 0.0);
    }
}
