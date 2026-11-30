//! 簡體／繁體正規化（應用端 OpenCC `t2s`，不是 OpenSearch plugin）。
//!
//! 關鍵字搜尋把 `title`／`summary`／`body` 轉成簡體再寫進 `*_s`，查詢字串也走同一條
//! 轉換。兩邊的表不一致時，繁體查詢會**靜默**漏掉簡體文件——所以轉換器載入失敗必須
//! 讓行程起不來，不能退回「照原文索引」。
//!
//! **索引端**用 `t2s` 不用 `tw2sp`：後者會連詞彙一起改（例如台灣用語對到大陸用語），
//! 而「档案」「资讯」在大陸用語裡也是常用詞——索引改成 `tw2sp` 會讓查「檔案」的人
//! 找不到簡體的「档案局」（2026-11-24 實測）。
//!
//! **查詢端**另外做兩岸用詞展開（[`lexical_variants`]）：同一個詞再多查 `tw2sp`（台灣詞→大陸詞）
//! 與 `t2s(s2twp)`（大陸詞→台灣詞再轉簡體字形），三者 OR。索引不變、可隨時關掉。

use std::sync::LazyLock;

use ferrous_opencc::{OpenCC, config::BuiltinConfig};

/// 查詢端兩岸用詞展開的版本（換字典或規則時改這裡，評估結果要記錄這個值）。
pub const LEXICAL_VARIANTS_VERSION: &str = "opencc-tw2sp+s2twp/ferrous-opencc-0.4.0";

/// 寫進 `text_norm_version` 的識別字串。
///
/// 轉換表或 crate 版本換了就要改這裡，否則重建前後的文件看起來一樣、
/// 缺轉換的舊文件也無從用這個欄位算出來。
pub const TEXT_NORM_VERSION: &str = "opencc-t2s/ferrous-opencc-0.4.0";

static CONVERTER: LazyLock<Result<OpenCC, String>> = LazyLock::new(|| {
    OpenCC::from_config(BuiltinConfig::T2s).map_err(|err| {
        format!(
            "簡繁轉換表載入失敗（{TEXT_NORM_VERSION}）：{err}。\
             關鍵字搜尋不能在沒有轉換的情況下啟動，否則繁體查詢會靜默漏掉簡體文件。\
             請確認 indexer 有帶 ferrous-opencc 的 t2s-conversion feature 後重新建置"
        )
    })
});

/// 查詢端兩岸用詞展開用的兩張表（`tw2sp`、`s2twp`）。只有查詢會用到，索引不用。
static TW2SP: LazyLock<Result<OpenCC, String>> =
    LazyLock::new(|| load(BuiltinConfig::Tw2sp, "tw2sp"));
static S2TWP: LazyLock<Result<OpenCC, String>> =
    LazyLock::new(|| load(BuiltinConfig::S2twp, "s2twp"));

fn load(config: BuiltinConfig, name: &str) -> Result<OpenCC, String> {
    OpenCC::from_config(config).map_err(|err| {
        format!(
            "兩岸用詞轉換表 {name} 載入失敗（{LEXICAL_VARIANTS_VERSION}）：{err}。\
             請確認 indexer 有帶 ferrous-opencc 的 t2s-conversion 與 s2t-conversion feature"
        )
    })
}

/// 強制建好轉換器。失敗回 `Err`，呼叫端應中止啟動。
///
/// 不在這裡把錯誤吞掉：`to_simplified` 若在轉換器壞掉時改回傳原文，
/// 索引與查詢會各自「看起來成功」但對不到。
pub fn init() -> Result<(), String> {
    for table in [&*CONVERTER, &*TW2SP, &*S2TWP] {
        if let Err(err) = table.as_ref() {
            return Err(err.clone());
        }
    }
    Ok(())
}

/// 轉成簡體。已是簡體、ASCII、空字串都原樣回來（轉換表沒有對應時 OpenCC 保留原字）。
///
/// 轉換器沒建成功就 panic，不回傳原文。正常啟動路徑會先呼叫 [`init`]，
/// 走到這裡還是 `Err` 代表有人繞過啟動檢查。
#[must_use]
pub fn to_simplified(text: &str) -> String {
    match CONVERTER.as_ref() {
        Ok(converter) => converter.convert(text),
        Err(err) => {
            panic!("簡繁轉換尚未就緒就被呼叫：{err}。啟動流程必須先呼叫 script::init() 並處理錯誤")
        }
    }
}

/// 查詢詞的兩岸用詞變體（**不含** [`to_simplified`] 的主變體），已去重、順序固定。
///
/// - `tw2sp(text)`：台灣用語 → 大陸用語（「軟體」→「软件」）。
/// - `t2s(s2twp(text))`：大陸用語 → 台灣用語、再轉成簡體字形，用來對上台灣文件的 `*_s`
///   （「软件」→「軟體」→「软体」）。
///
/// 兩者都和主變體相同時回空 vec——人名、CVE 編號、英文不會多出任何子查詢。
/// 已知代價：一個詞可能多對到語意較寬的詞（「文件」也會查「档案」「文档」），召回換精確率。
#[must_use]
pub fn lexical_variants(text: &str) -> Vec<String> {
    let primary = to_simplified(text);
    let tw2sp = convert(&TW2SP, "tw2sp", text);
    let back = to_simplified(&convert(&S2TWP, "s2twp", text));
    let mut out: Vec<String> = Vec::with_capacity(2);
    for v in [tw2sp, back] {
        if v != primary && !out.contains(&v) {
            out.push(v);
        }
    }
    out
}

fn convert(table: &LazyLock<Result<OpenCC, String>>, name: &str, text: &str) -> String {
    match table.as_ref() {
        Ok(c) => c.convert(text),
        Err(err) => {
            panic!("{name} 尚未就緒就被呼叫：{err}。啟動流程必須先呼叫 script::init() 並處理錯誤")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 2026-11-24 實測表：兩岸都要對得到，且人名／編號不多出子查詢。
    #[test]
    fn lexical_variants_cover_both_directions() {
        assert_eq!(lexical_variants("軟體"), vec!["软件"]);
        assert_eq!(lexical_variants("软件"), vec!["软体"]);
        assert_eq!(lexical_variants("網路"), vec!["网络"]);
        assert_eq!(lexical_variants("网络"), vec!["网路"]);
        assert_eq!(lexical_variants("駭客"), vec!["黑客"]);
        assert_eq!(lexical_variants("黑客"), vec!["骇客"]);
        assert_eq!(lexical_variants("伺服器"), vec!["服务器"]);
    }

    #[test]
    fn lexical_variants_leave_names_and_identifiers_alone() {
        assert!(lexical_variants("秦剛").is_empty());
        assert!(lexical_variants("CVE-2026-0001").is_empty());
        assert!(lexical_variants("ransomware").is_empty());
        assert!(lexical_variants("").is_empty());
    }

    /// 已知代價，釘住：換字典版本時這裡先紅。
    #[test]
    fn lexical_variants_known_broadening_is_pinned() {
        assert_eq!(lexical_variants("檔案"), vec!["文件"]);
        assert_eq!(lexical_variants("文件"), vec!["文档", "档案"]);
        assert_eq!(lexical_variants("王資訊"), vec!["王信息"]);
    }

    #[test]
    fn init_loads_the_converter() {
        assert!(
            init().is_ok(),
            "轉換表載入失敗時行程不該繼續，否則會靜默用未轉換的文字索引"
        );
    }

    #[test]
    fn traditional_names_become_simplified() {
        assert_eq!(to_simplified("秦剛"), "秦刚");
        assert_eq!(to_simplified("外長"), "外长");
        assert_eq!(to_simplified("華春瑩"), "华春莹");
    }

    #[test]
    fn ascii_and_cve_identifiers_are_unchanged() {
        assert_eq!(to_simplified("ransomware"), "ransomware");
        assert_eq!(to_simplified("CVE-2026-0001"), "CVE-2026-0001");
    }

    #[test]
    fn already_simplified_text_is_unchanged() {
        assert_eq!(to_simplified("秦刚外长"), "秦刚外长");
    }

    #[test]
    fn empty_string_stays_empty() {
        assert_eq!(to_simplified(""), "");
    }

    #[test]
    fn conversion_is_idempotent() {
        let once = to_simplified("秦剛是外長，華春瑩說明細節");
        assert_eq!(to_simplified(&once), once);
    }

    #[test]
    fn japanese_sample_is_pinned() {
        // 假名不在簡繁表裡。「東」在 t2s 會變成「东」（與中文「東」同一條），
        // 「渋」不轉。整句釘住，換字典版本時這個測試會先紅，而不是讓日文文件
        // 的 `*_s` 悄悄變成另一套字形。
        assert_eq!(to_simplified("東京都の渋谷"), "东京都の渋谷");
    }
}
