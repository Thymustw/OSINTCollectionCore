//! 用 [`name_lexicon::NameScanner`] 掃 stdin 的文字，把命中以 TSV 寫到 stdout。離線評估用的通用工具，
//! 不含任何名單或語料；比對行為完全來自函式庫（這裡不重做任何比對邏輯）。
//!
//! ```bash
//! cargo build -p name-lexicon --example scan_tsv --release
//! target/release/examples/scan_tsv patterns.tsv < inputs.tsv > hits.tsv
//! ```
//!
//! # 輸入
//!
//! pattern 檔（第一個參數），每行 `<pattern 識別碼>\t<pattern 原文>`；空行與 `#` 開頭的行略過。
//! stdin，每行 `<輸入識別碼>\t<文字>`。
//!
//! 兩者的第二欄都用同一套跳脫（呼叫端編碼、這裡解碼後才掃，offset 才對得回原文）：
//! `\\` → 反斜線、`\t` → tab、`\n` → 換行、`\r` → CR。其他 `\x` 與行尾落單的反斜線視為格式錯誤。
//! 識別碼不可含 tab 與換行。行只以 `\n` 分隔。
//!
//! # 輸出（每行第一欄是記錄種類）
//!
//! - `D\t<pattern 識別碼>\t<較早的 pattern 識別碼>`：這個 pattern 經 `fold_for_scan` 後與較早的 pattern 相同。
//!   自動機對相同的 pattern 只會回報其中一個，所以命中時這裡把同組的每個 pattern 各輸出一行 `H`。
//! - `S\t<pattern 識別碼>`：摺疊後為空，沒有進掃描器（`NameScanner::skipped_empty`）。
//! - `H\t<輸入識別碼>\t<pattern 識別碼>\t<起>\t<訖>\t<逐字相同 0|1>\t<原文寫法>`：offset 以**字元**計、左閉右開。
//!   「原文寫法」是原文在該範圍的字串（長度等於 pattern，不含前後文），同樣跳脫。
//!   「逐字相同」是它與 pattern 原文逐字元完全相同（區分大小寫、全半形、繁簡）；只是多一個旗標，不影響掃描。
//! - `E\t<輸入行數>\t<解碼後總字元數>\t<掃描器命中數>`：結尾記錄。沒看到這一行代表輸出不完整。
//!   「掃描器命中數」是 `NameScanner::scan` 回傳的筆數（同組 pattern 展開前）。
//!
//! 錯誤訊息只報行號與原因，不印出輸入內容。exit code：0 正常；2 用法、格式或 I/O 錯誤。

use std::collections::HashMap;
use std::io::{BufRead, BufWriter, Write};
use std::process::ExitCode;

use name_lexicon::{NameScanner, fold_for_scan};

fn unescape(field: &str) -> Result<String, String> {
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some(_) => return Err("不認得的跳脫序列（只接受 \\\\ \\t \\n \\r）".to_owned()),
            None => return Err("行尾有落單的反斜線".to_owned()),
        }
    }
    Ok(out)
}

fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(c),
        }
    }
    out
}

/// 一行拆成（識別碼, 解碼後的第二欄）。行尾的 `\n` 先去掉；只切第一個 tab。
fn split_line(line: &str) -> Result<(&str, String), String> {
    let line = line.strip_suffix('\n').unwrap_or(line);
    let (id, field) = line
        .split_once('\t')
        .ok_or_else(|| "缺少 tab 分隔的第二欄".to_owned())?;
    Ok((id, unescape(field)?))
}

struct Patterns {
    ids: Vec<String>,
    originals: Vec<String>,
    /// pattern 索引 → 同組（摺疊後相同）的全部 pattern 索引，含自己。
    group_of: Vec<usize>,
    groups: Vec<Vec<usize>>,
}

fn load_patterns(path: &str) -> Result<Patterns, String> {
    let content =
        std::fs::read_to_string(path).map_err(|err| format!("讀不到 pattern 檔 {path}：{err}"))?;
    let (mut ids, mut originals) = (Vec::new(), Vec::new());
    for (n, line) in content.split('\n').enumerate() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (id, pattern) =
            split_line(line).map_err(|err| format!("pattern 檔第 {} 行：{err}", n + 1))?;
        ids.push(id.to_owned());
        originals.push(pattern);
    }
    let mut first_by_fold: HashMap<String, usize> = HashMap::new();
    let mut group_of = Vec::with_capacity(originals.len());
    let mut groups: Vec<Vec<usize>> = Vec::new();
    for (i, original) in originals.iter().enumerate() {
        let group = *first_by_fold
            .entry(fold_for_scan(original))
            .or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
        groups[group].push(i);
        group_of.push(group);
    }
    Ok(Patterns {
        ids,
        originals,
        group_of,
        groups,
    })
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().collect();
    let [_, pattern_path] = args.as_slice() else {
        return Err("用法：scan_tsv <pattern 檔> < 輸入 > 命中（格式見檔頭說明）".to_owned());
    };
    name_lexicon::init().map_err(|err| err.to_string())?;
    let patterns = load_patterns(pattern_path)?;
    let scanner = NameScanner::new(&patterns.originals).map_err(|err| err.to_string())?;

    let io_err = |err: std::io::Error| format!("寫 stdout 失敗：{err}");
    let mut out = BufWriter::new(std::io::stdout().lock());
    for &skipped in scanner.skipped_empty() {
        writeln!(out, "S\t{}", patterns.ids[skipped]).map_err(io_err)?;
    }
    for members in &patterns.groups {
        for &later in &members[1..] {
            // 摺疊後為空的 pattern 彼此也會同組，但它們已經列在 S，不會命中。
            if !scanner.skipped_empty().contains(&later) {
                writeln!(
                    out,
                    "D\t{}\t{}",
                    patterns.ids[later], patterns.ids[members[0]]
                )
                .map_err(io_err)?;
            }
        }
    }

    let (mut inputs, mut total_chars, mut matches) = (0_u64, 0_u64, 0_u64);
    let mut stdin = std::io::stdin().lock();
    let mut line = String::new();
    loop {
        line.clear();
        let read = stdin
            .read_line(&mut line)
            .map_err(|err| format!("讀 stdin 第 {} 行失敗：{err}", inputs + 1))?;
        if read == 0 {
            break;
        }
        inputs += 1;
        let (id, text) = split_line(&line).map_err(|err| format!("stdin 第 {inputs} 行：{err}"))?;
        let chars: Vec<char> = text.chars().collect();
        total_chars += chars.len() as u64;
        for m in scanner.scan(&text) {
            matches += 1;
            let surface: String = chars[m.start_char..m.end_char].iter().collect();
            let escaped = escape(&surface);
            for &member in &patterns.groups[patterns.group_of[m.pattern]] {
                writeln!(
                    out,
                    "H\t{id}\t{}\t{}\t{}\t{}\t{escaped}",
                    patterns.ids[member],
                    m.start_char,
                    m.end_char,
                    u8::from(surface == patterns.originals[member]),
                )
                .map_err(io_err)?;
            }
        }
    }
    writeln!(out, "E\t{inputs}\t{total_chars}\t{matches}").map_err(io_err)?;
    out.flush().map_err(io_err)
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("scan_tsv：{message}");
            ExitCode::from(2)
        }
    }
}
