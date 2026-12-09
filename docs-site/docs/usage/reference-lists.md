# 外部參考名單

這頁說明如何把外部整理好的「名稱與別名」清單（例如資安組織的別名表、政府機關中英對照）匯入系統、如何查看與切換版本，
以及系統怎麼用名單找出可能相同的實體。

---

## 這是什麼

很多對象有好幾個名字：同一個駭客組織，不同資安廠商各有各的叫法；同一個政府機關有中文名、英文名、簡體寫法。
外部參考名單就是別人已經整理好的對照表。系統會用它找出「可能是同一個對象」的實體，**只產生待人工審核的候選**，
不會自己合併。

!!! note "目前能做到哪裡"
    可以匯入、查看、切換名單版本；系統在比對實體時會查名單，把可能相同的兩個實體放進待審佇列（見下方
    「名單怎麼產生候選」）。匯入名單本身不會改變任何實體，也不會自動合併。
    在文章內文裡找名單上的名稱，這個功能還沒有做。

支援的來源格式：

| 格式代號 | 來源 | 取什麼 |
|---|---|---|
| `attack-stix` | MITRE ATT&CK enterprise 的 STIX 檔 | 駭客組織（排除已撤銷、已棄用的），名稱與別名 |
| `tw-gov-csv` | 政府資料開放平臺「機關名錄雙語詞彙」CSV | 機關中文名與英文名 |
| `wikidata-json` | Wikidata 的 `wbgetentities` 查詢結果 | 各語言的名稱與別名 |
| `custom-csv` | 自己整理的 CSV（欄位 `external_id,entity_type,canonical_name,alias,lang`） | 補外部來源沒有的慣用稱呼 |

## 誰能操作

| 動作 | 需要的角色 |
|---|---|
| 查看名單 | viewer 以上 |
| 匯入新版本、切換版本 | **admin** |

匯入與切換都會留下稽核紀錄。

## 查看目前有哪些名單

```bash
curl -s -H "Authorization: Bearer $TOKEN" "$API/reference-lists"
```

回應的 `lists` 陣列每一項有四個欄位：

| 欄位 | 內容 |
|---|---|
| `list` | 名單名稱（`name`）、來源網址（`source_url`）、授權（`license`）、**必須附上的顯名／版權聲明全文**（`attribution`） |
| `active_version` | 目前使用中的版本：版本標籤（`version`）、筆數（`entry_count`、`alias_count`）、截掉的別名數、匯入時間與匯入者。沒有使用中的版本時是 `null` |
| `version_count` | 這份名單總共匯入過幾個版本 |
| `key_normalizer_current` | 這份名單現在能不能拿來比對。`false` 表示不能：沒有使用中的版本（`active_version` 是 `null`），或名單是用舊版的名稱比對規則匯入的（見本頁最後的「限制」） |

對外呈現名單內容時，請一併呈現 `list.attribution`。

用命令列查看會得到表格：

```text
$ osint-cli reference-list list
│ 名單                    ┆ active 版本 ┆ entries ┆ aliases ┆ 版本數 ┆ 授權 …
│ mitre-attack-enterprise ┆ 20.1        ┆ 178     ┆ 608     ┆ 1      ┆ https://attack.mitre.org/…
│ tw-gov-agencies         ┆ 2026-12-08  ┆ 101     ┆ 202     ┆ 1      ┆ 政府資料開放授權條款第 1 版
共 2 筆
```

## 匯入名單

匯入使用命令列工具 `osint-cli`（需要 Rust 開發環境，屬於進階操作）。它在你的電腦上讀取原始檔、計算檔案的
SHA-256 指紋，再呼叫系統的管理 API。原始檔不會上傳，只送出解析後的名稱清單。

```bash
export OSINT_API_TOKEN=<admin 角色的 API 憑證>
osint-cli reference-list import --list tw-gov-agencies --file govenorgan.csv --format tw-gov-csv \
  --version 2026-12-08 --source-url https://www.gov.tw/govenorgan.csv \
  --license "政府資料開放授權條款第 1 版" \
  --attribution "資料來源：行政院人事行政總處／中華民國政府入口網，機關名錄雙語詞彙"
```

第一次匯入某個來源時，先加 `--dry-run` 看解析結果，不會真的送出。

實際匯入的輸出長這樣（機關名錄，每個機關有中文和英文兩個名稱）：

```text
結果：imported　名單 tw-gov-agencies 版本 2026-12-08（active=true）
entries 101、aliases 202、截斷 0、合併 0、空 key 丟棄 0；被換下的舊版本：（無）
```

ATT&CK 的 STIX 檔本身就帶版本號，可以省略 `--version`。

結果的 `outcome`：

| 值 | 意思 |
|---|---|
| `imported` | 建立了新版本，並切換成使用中 |
| `unchanged` | 同一個檔案（指紋相同）已經匯入過，什麼都沒做 |

!!! warning "顯名聲明是必填的"
    有些來源的授權要求附上版權或出處聲明。匯入時 `--attribution` 必須填，內容請照來源的要求原文填寫。

## 名稱怎麼比對

系統比對名稱時會：把繁體轉成簡體（「國家安全部」和「国家安全部」視為相同）、全形轉半形、不分大小寫、
忽略空白與標點（`APT 28`、`APT-28`、`APT28` 視為相同）。

因此只差在符號的名稱會被當成同一個（例如 `AT&T` 和 `ATT`）。名單只產生候選，最後仍由人判斷。

## 名單怎麼產生候選

候選是在系統**比對某個實體**時產生的：你對實體執行 `POST /api/v1/entities/{id}/resolve`，或匯入 STIX 檔之後系統對新實體
自動做的那一次。匯入名單當下不會產生候選。

規則很單純：兩個**同類型**的實體，名稱都出現在**同一份名單的同一筆條目**裡，就配成一筆待審候選。
例如 ATT&CK 的 `G0007` 同時列了 `APT28` 與 `Fancy Bear`；系統裡各有一個類型是 `threat_actor` 的實體叫這兩個名字，
就會被配成一對，比對方法（`method`）標為 `reference_list`。

| 情況 | 分數 | 說明 |
|---|---|---|
| 一般 | `0.80` | 兩個名稱在那份名單裡都只對到同一筆條目 |
| 歧義 | `0.45` | 其中一個名稱在同一份名單裡對到不只一筆條目 |

幾件要知道的事：

- **只產生待審候選，不會自己合併。** 即使開啟自動合併，名單比對預設也不在允許自動合併的方法清單內
  （見[設定檔](../reference/configuration.md)的 `eligible_methods`）。
- **只比同類型。** 被建成「組織」的實體不會對上名單裡的「威脅行為者」條目，即使名稱一模一樣。
- **預設只查三種類型**：組織（`organization`）、威脅行為者（`threat_actor`）、人物（`person`）。
- 比對只在系統內部進行，不會把名稱送到外部服務。

### 「歧義」是什麼意思

同一個名稱在同一份名單裡指向不只一筆條目時，名單本身無法告訴你它指的是哪一個。實際例子：ATT&CK 裡 `Thrip`
既是 `G0030`（Lotus Blossom）的別名，也是 `G0076`（Thrip）自己的名稱。於是「叫 `Lotus Blossom` 的實體」和
「叫 `Thrip` 的實體」會被配成候選，但分數只有 `0.45`，候選內容標示 `ambiguous: true`，並列出那個名稱對到的全部條目
（`entries_for_key`）。請把這種候選當成「值得看一眼」，不是「名單說它們相同」。

### 到哪裡看、怎麼核准

```bash
# 待審的名單候選（viewer 以上）
curl -s -H "Authorization: Bearer $TOKEN" \
  "$API/resolution-candidates?status=pending&method=reference_list"

# 核准＝合併（operator 以上）。survivor_id 填要留下來的那一個實體
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"survivor_id":"<實體 id>","reason":"ATT&CK G0007"}' \
  "$API/resolution-candidates/<候選 id>/approve"

# 駁回（operator 以上）
curl -s -X POST -H "Authorization: Bearer $TOKEN" "$API/resolution-candidates/<候選 id>/reject"
```

候選的 `evidence.hits` 會告訴你依據是什麼：

| 欄位 | 內容 |
|---|---|
| `list`、`list_version` | 哪一份名單、哪個版本 |
| `entry_external_id`、`entry_canonical_name` | 對到名單的哪一筆條目（例如 `G0007`、`APT28`） |
| `entity_a`、`entity_b` | 兩個實體各自是哪個名稱對上的（`matched_alias`），以及那個名稱在名單裡對到哪些條目（`entries_for_key`） |
| `ambiguous` | 這一筆是否歧義 |

`evidence.truncated` 為 `true` 表示這次比對碰到數量上限，可能還有沒列出的配對。

同一對實體重新比對不會多出第二筆候選：還在待審的會更新內容，已經審過的不會被改動。

## 切換回舊版本

新版本有問題時，可以切回之前的版本：

```bash
osint-cli reference-list activate --list tw-gov-agencies --version 2026-11-01
```

切換不會刪除任何版本的資料，之後可以再切回來。

## 限制

- 每個對象最多保留 64 個別名，超過的會截掉（匯入結果會告訴你截掉幾個）。
- 單次最多匯入 200,000 筆，超過整批拒收，請拆成多份名單。
- 目前沒有刪除舊版本、或停用整份名單的功能。
- 系統無法驗證你提供的原始檔是否真的來自官方來源，下載時請自行確認來源。
- 名單比對只在同類型的實體之間進行，而且實體名稱的寫法要跟名單上的寫法對得起來；寫法不同、簡繁不同時可能配不到。
- 名稱比對規則改版後，舊規則匯入的名單會停止產生候選（`key_normalizer_current` 變成 `false`），
  而且把同一個檔案重新匯入無法修復。

這幾項的細節與替代做法見[已知限制](../architecture/limitations.md)的「外部參考名單的範圍」。
