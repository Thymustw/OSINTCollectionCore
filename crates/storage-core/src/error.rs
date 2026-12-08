//! 穩定的 storage 錯誤分類。後端原文可留在 `message`，但必須先遮罩密文。

use std::fmt::Write as _;

/// Storage adapter 的穩定錯誤分類（對齊 `STORAGE_ARCHITECTURE.md` §19）。
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("儲存後端 `{backend}` 目前不可用：{message}")]
    Unavailable {
        backend: &'static str,
        message: String,
    },
    #[error("儲存後端 `{backend}` 逾時：{message}。請稍後再試或把批次調小")]
    Timeout {
        backend: &'static str,
        message: String,
    },
    #[error("寫入衝突：{message}")]
    Conflict { message: String },
    #[error("資料約束不符：{message}")]
    ConstraintViolation { message: String },
    #[error("找不到資料：{message}")]
    NotFound { message: String },
    #[error("儲存後端拒絕存取：{message}")]
    PermissionDenied { message: String },
    #[error("儲存容量或配額不足：{message}")]
    CapacityExceeded { message: String },
    #[error("資料可能已損壞：{message}")]
    CorruptionSuspected { message: String },
    #[error("後端 `{backend}` 不支援 capability `{capability}`")]
    UnsupportedCapability {
        backend: &'static str,
        capability: &'static str,
    },
    #[error("需要先跑 migration：{message}")]
    MigrationRequired { message: String },
    #[error("儲存設定不正確：{message}")]
    Configuration { message: String },
    #[error("儲存後端 `{backend}` 發生未分類錯誤：{message}")]
    Unknown {
        backend: &'static str,
        message: String,
    },
}

impl StorageError {
    /// 這個錯誤是不是「資料本身的問題，重試同一筆也一樣壞」。
    ///
    /// 給事件 consumer 的原地重試分類用（KNOWN_GAPS §32，`core_events::retry_in_place`）：
    /// `true` → 寫 failed_events 後提交；`false` → 退避後原地重試同一則。
    ///
    /// | 變體 | 結果 | 理由 |
    /// |---|---|---|
    /// | `ConstraintViolation` | 永久 | FK／NOT NULL／CHECK／型別不符（PG 23xxx、22P02；Neo4j 約束、Cypher 參數錯誤）：重送一樣違反 |
    /// | `CorruptionSuspected` | 永久 | 特定列解碼失敗、列舉編碼錯誤：同一筆資料重讀一樣壞 |
    /// | `Unavailable`／`Timeout`／`CapacityExceeded` | 暫時 | 後端連不上、逾時、連線池逾時、配額 |
    /// | `Conflict` | 暫時 | 寫入衝突多半是並行競賽，重做會看到新狀態 |
    /// | `NotFound` | 暫時 | 未被呼叫端處理的 NotFound 多是另一個投影還沒追上 |
    /// | `PermissionDenied`／`Configuration`／`MigrationRequired`／`UnsupportedCapability` | 暫時 | 環境問題，**每一則**都會失敗；寧可卡住讓人修，不要把整段流量倒進 failed_events |
    /// | `Unknown` | 暫時 | 不確定時歸暫時性（寧可卡住看得到 lag，不要靜默丟） |
    #[must_use]
    pub fn is_permanent(&self) -> bool {
        matches!(
            self,
            Self::ConstraintViolation { .. } | Self::CorruptionSuspected { .. }
        )
    }

    /// 把可能含 DSN／密碼的字串遮罩後放進錯誤訊息。
    #[must_use]
    pub fn sanitize(raw: &str) -> String {
        redact_secrets(raw)
    }
}

/// 遮罩 URL 裡的 user:password，以及常見密文參數。
pub fn redact_secrets(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for token in raw.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        let _ = write!(out, "{}", redact_token(token));
    }
    if out.is_empty() {
        redact_token(raw)
    } else {
        out
    }
}

fn redact_token(token: &str) -> String {
    let mut s = token.to_string();
    if let Some(scheme_end) = s.find("://") {
        let rest = &s[scheme_end + 3..];
        if let Some(at) = rest.find('@') {
            let creds = &rest[..at];
            if let Some(colon) = creds.find(':') {
                let user = &creds[..colon];
                let prefix = &s[..scheme_end + 3];
                let suffix = &rest[at..];
                s = format!("{prefix}{user}:***{suffix}");
            }
        }
    }
    for key in ["password=", "PASSWORD=", "token=", "secret=", "Secret="] {
        if let Some(idx) = s.find(key) {
            let start = idx + key.len();
            let end = s[start..]
                .find(['&', ' ', ';', '"', '\''])
                .map(|n| start + n)
                .unwrap_or(s.len());
            s.replace_range(start..end, "***");
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_postgres_password() {
        let raw = "error postgres://osint:s3cret@127.0.0.1:5432/osint_core timeout";
        let out = redact_secrets(raw);
        assert!(out.contains("osint:***@127.0.0.1:5432"), "{out}");
        assert!(!out.contains("s3cret"), "{out}");
    }

    #[test]
    fn only_data_errors_are_permanent() {
        let permanent = [
            StorageError::ConstraintViolation {
                message: "x".into(),
            },
            StorageError::CorruptionSuspected {
                message: "x".into(),
            },
        ];
        for err in &permanent {
            assert!(err.is_permanent(), "{err}");
        }
        let transient = [
            StorageError::Unavailable {
                backend: "postgres",
                message: "x".into(),
            },
            StorageError::Timeout {
                backend: "postgres",
                message: "連線池等待逾時".into(),
            },
            StorageError::Conflict {
                message: "x".into(),
            },
            StorageError::NotFound {
                message: "x".into(),
            },
            StorageError::PermissionDenied {
                message: "x".into(),
            },
            StorageError::CapacityExceeded {
                message: "x".into(),
            },
            StorageError::UnsupportedCapability {
                backend: "x",
                capability: "y",
            },
            StorageError::MigrationRequired {
                message: "x".into(),
            },
            StorageError::Configuration {
                message: "x".into(),
            },
            StorageError::Unknown {
                backend: "neo4j",
                message: "x".into(),
            },
        ];
        for err in &transient {
            assert!(!err.is_permanent(), "{err}");
        }
    }

    #[test]
    fn redacts_password_query() {
        let out = redact_secrets("failed password=super-secret&x=1");
        assert_eq!(out, "failed password=***&x=1");
    }
}
