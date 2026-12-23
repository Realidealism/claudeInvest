# 03 派工 Prompt 模板

> 按需讀取檔。要寫派工 prompt 時讀，配合 `.claude/rules/01_dispatch.md` 使用。
> `【】`是填空。範例中的檔名與情境是示意，派工時以當下實況為準。

## 每個 prompt 都要有的東西

- 五段：背景與動機／目標／範圍（含「不要做」）／驗收條件／回報格式
- **agent 看不到你的對話歷史**，`Explore`、`Plan`、`review-readonly`、`classify-readonly` 連 CLAUDE.md 與 rules 都看不到。它需要的背景全部寫進 prompt，路徑寫絕對路徑。
- 其他型別的 agent 會載入 CLAUDE.md 與常駐 rules，但載入的是 **session 開始時的版本**。被驗物若是本 session 改過的制度檔，prompt 要明寫「從磁碟 Read 下列路徑，不要依你 context 裡已有的版本」。
- **主題涉及訊號工廠、訊號、防守、出場、進場過濾、評分或溫度計攻防時**（含只是要它想點子、找改善方向）：prompt 寫入主題索引的絕對路徑 `C:/Users/Real/.claude/projects/c--Claude-Invest/memory/INDEX_signal_factory.md`，要它照索引讀法第 2 點讀完全文再動手，並在回報裡對每個方案註明命中索引哪一條（沒有就寫沒有）。`Explore`、`Plan`、`review-readonly`、`classify-readonly` 看不到 MEMORY.md 的指標行，不寫就讀不到。收到回報後，每個方案由主對話自己對照索引；命中禁止條目的方案照 Rubric 4 處理，不轉述成可行建議。
- 回報格式永遠包含這兩句：「不確定處明確標注」「長產物寫到 `c:\Claude\Invest\tmp\【子目錄】\`，回報只傳路徑」。派 `review-readonly`、`Explore` 時第二句換成「報告全文放在最後一則回覆，總長 ≤【N】行；放不下時寫明省略了幾項」（兩者都是唯讀，沒有寫檔工具）；報告要留存就由主對話存檔
- Agent tool 呼叫時顯式傳 `model` 與 `effort`（每個模板標題都寫了該傳什麼；依據是 01_dispatch §3）
- 驗收與審查類的 prompt **不可**出現「應該沒問題」「我認為已完成」「確認一下」這類引導語，也不要描述實作過程

## 送出前自查（30 秒）

1. 一個完全不知道前情的人，只讀這份 prompt，知道要交什麼嗎？
2. 驗收條件能不能機械判定？（「找全」不行；「每個呼叫點列 檔案:行號，預期 X 目錄至少一處」可以）
3. 有沒有寫「不要做什麼」？
4. 回報長度有沒有上限？
5. 會改檔、跑專案程式或上網的 agent，使用者同意了嗎？（`web-fetch` 與查 Claude Code 官方文件的 `claude-code-guide` 除外，見 CLAUDE.md「Subagent 授權」）

---

## T1 搜尋／探勘 — `subagent_type: Explore`、`model: sonnet`、`effort: medium`

```
背景：【為什麼要找這個，找到後要拿來做什麼】
目標：【要找什麼——定義、呼叫點、慣例、資料流】
範圍：搜 【絕對路徑的目錄/glob】；不需要讀 【排除範圍，如 build/、dist/、tmp/】；唯讀，不得執行專案程式
驗收：【怎樣算找全——如「所有 import 此模組的檔案」「我預期 X 和 Y 目錄至少各一處，若沒有請明說」】
回報：條列「檔案:行號 — 一句話說明」，每條 ≤2 行；找不到就回報「未找到」＋已搜過的 pattern 清單；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤40 行；放不下時寫明省略了幾條、在哪些目錄
```

**範例**：
> 背景：多支 scraper 各有一份民國日期函式 `_roc_to_date`，打算把重複的抽成共用檔，要先知道有幾份、哪些邏輯相同、有誰從別的檔 import 它。
> 目標：找出 `_roc_to_date` 的所有定義，以及從其他檔 import 它的地方。
> 範圍：搜 c:\Claude\Invest\ 下的 .py；不需要讀 tmp\、build\、dist\、hermit_stock\、.claude\worktrees\（裡面是副本或無關程式）；唯讀，不得執行專案程式。
> 驗收：每個定義都列出，並註明函式主體（不含 docstring）和哪幾個定義相同；我預期 scrapers\ 內有多個定義、scrapers\ 以外至少有一處 import，若沒有請明說。
> 回報：兩節「定義」「從其他檔 import」，各條列「檔案:行號 — 一句話說明」，每條 ≤2 行；找不到就回報「未找到」＋已搜過的 pattern 清單；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤40 行；放不下時寫明省略了幾條、在哪些目錄。

## T2 實作 — `subagent_type: general-purpose`、`model: sonnet`、`effort: medium`（改跨檔共用的函式或 schema、要找齊呼叫處、原因不明的 bug 或時好時壞的測試用 `high`；先問使用者）

```
背景與動機：【要解什麼問題、為什麼現在做】
目標：【具體改什麼，一句話】
作法：【已確立的方案；有參考實作就給 檔案:行號】
範圍：只改 【檔案清單】；不要動 【明確排除——周邊重構、格式、其他訊號】；不要 commit
驗收：【可機械判定——測試指令與預期結果 / 實跑指令與預期輸出】
回報：改了哪些檔（檔案:行號 + 一句話）、驗收指令的實際輸出原文；不確定處明確標注；總長 ≤【N】行，放不下的 diff 或輸出寫到 `c:\Claude\Invest\tmp\【子目錄】\`，回報傳路徑；判定通過與否的那幾行（含所有 fail／skip／error 行）一定要貼在回報裡，為此可超過上限
```

**範例**：
> 背景與動機：用 tools/patch_file.py 改檔時，常想先看差異再決定要不要寫入；目前寫入後才看得到，不對就得再還原。
> 目標：`patch_files` 加 keyword 參數 `dry_run=False`；設為 True 時照常檢查並印出差異，但不寫任何檔，每個檔的標題行印 `would patch` 而不是 `patched`。
> 作法：檢查都在寫入之前做完，在開始寫暫存檔之前判斷 `dry_run` 即可；參數寫法參考同函式的 `check`（c:\Claude\Invest\tools\patch_file.py:142）；檔頭說明寫「寫入後才印差異」的那句（第 31–32 行）要跟著改。
> 範圍：只改 c:\Claude\Invest\tools\patch_file.py 與 c:\Claude\Invest\tests\test_patch_file.py；不要動既有的檢查與錯誤訊息、不要順手重構或改格式；不要 commit。
> 驗收：新增兩條測試。(1) `dry_run=True` 時檔案內容不變，而且標題行以外的輸出和實際寫入時相同。(2) `dry_run=True` 時，刪掉一個函式卻沒列在 `removed` 的編輯仍丟出 `PatchRefused`。在 c:\Claude\Invest 執行 `python -m pytest tests/test_patch_file.py -q`，全部通過、沒有 skip。
> 回報：改了哪些檔（檔案:行號 + 一句話）、pytest 的輸出原文；不確定處明確標注；總長 ≤30 行，放不下的 diff 或輸出寫到 `c:\Claude\Invest\tmp\patch_dry_run\`，回報傳路徑；判定通過與否的那幾行（含所有 fail／skip／error 行）一定要貼在回報裡，為此可超過上限。

## T3 重構 — `subagent_type: general-purpose`、`model: sonnet`、`effort: high`（先問使用者；設計拿不準先派 `Plan`）

```
背景與動機：【現在的痛點；為什麼值得動】
目標：【重構後的形狀】
不變量：【行為必須完全不變的部分＋怎麼證明——測試、bit-identical 對照、輸出 diff】
範圍：【檔案清單】；不要順手改 【格式、命名、無關 dead code】；不要 commit
驗收：【不變量的證明指令＋預期結果】
回報：結構前後對照（簡述）、驗收輸出原文、被迫做的取捨；不確定處明確標注；總長 ≤【N】行，放不下的內容寫到 `c:\Claude\Invest\tmp\【子目錄】\`，回報傳路徑；判定通過與否的那幾行（含所有 fail／skip／error 行）一定要貼在回報裡，為此可超過上限
```

**範例**：
> 背景與動機：四支 scraper 各自複製了同一個民國日期函式 `_roc_to_date`（邏輯相同，只有 docstring 與參數標注不同），改一處要同步四處。
> 目標：抽到新檔 c:\Claude\Invest\scrapers\_roc_date.py，四檔改成 import，函式名稱不變；四檔因此用不到的 import 一併刪掉。
> 不變量：函式邏輯照搬，四檔的解析結果完全不變；docstring 合併成一份，列出四檔各自的輸入格式。證明：四檔共用同一個函式物件，再由既有測試驗這個函式。
> 範圍：c:\Claude\Invest\scrapers\ 下的 dividend_calendar.py、market_holidays.py、shareholder_meetings.py、short_cover_calendar.py 與新檔；其他 scraper 的同名函式邏輯不同，不要動；不要順手改格式、命名、無關 dead code；不要 commit。
> 驗收：在 c:\Claude\Invest 依序執行。(1) `python -c "from scrapers import dividend_calendar as a, market_holidays as b, shareholder_meetings as c, short_cover_calendar as d; print(a._roc_to_date is b._roc_to_date is c._roc_to_date is d._roc_to_date)"` 印出 True。(2) `python -m pytest tests/test_market_holidays.py -q` 全部通過。(3) `ruff check --select F scrapers/_roc_date.py scrapers/dividend_calendar.py scrapers/market_holidays.py scrapers/shareholder_meetings.py scrapers/short_cover_calendar.py` 只剩改之前就有的一項：shareholder_meetings.py 的 `requests` 沒用到。(4) `git status --short -- scrapers` 只列出那四檔與新檔。
> 回報：重構前後的結構對照（簡述，含新檔路徑）、四條指令的輸出原文、被迫做的取捨；不確定處明確標注；總長 ≤40 行，放不下的內容寫到 `c:\Claude\Invest\tmp\roc_date\`，回報傳路徑；判定通過與否的那幾行（含所有 fail／skip／error 行）一定要貼在回報裡，為此可超過上限。

## T4 研究 — `subagent_type: general-purpose`、`model: sonnet`、`effort: medium`（先問使用者；結論要拿來做高風險決策時改 `model: opus`、`effort: high`）

```
背景：【要回答什麼決策；答案會怎麼被使用】
問題：【具體問句，可多個，編號】
來源優先序：【官方文件 > 原始碼 > issue/論壇；本專案內部問題則 repo 優先】
限制：對外請求不得包含使用者姓名、email、專案名稱
驗收：每個結論附來源（URL 或 檔案:行號）與支持它的原文片段；查不到的明說「查無」並列出查過哪裡，不得推測補位
回報：每個問題一節：結論一句話 + 證據 + 信心（高/中/低與原因）；不確定處明確標注；總長 ≤50 行，細節落檔傳路徑
```

**範例**：
> 背景：想把盤中 sweeper 從輪詢改成 websocket，需先確認 SDK 支援度，答案決定要不要立案。
> 問題：(1) 目前安裝的版本是否支援 tick websocket 訂閱 200 檔以上？(2) 斷線重連是 SDK 內建還是要自己寫？
> 來源優先序：官方文件與 SDK 原始碼（site-packages 內）優先，部落格文章僅作線索。
> 驗收：每個結論附文件 URL 或原始碼 檔案:行號；查不到就寫「查無」。
> 回報：兩節，各為 結論＋證據＋信心；不確定處明確標注；總長 ≤50 行。

## T5 對抗審查 — `subagent_type: review-readonly`、`model: opus`、`effort: high`（高風險決策用 `xhigh`；唯讀所以自動授權）

fresh context：prompt 不含實作過程、不含你自己的結論。你自己就是 opus 時照派，價值在對方沒有沉沒成本。

```
背景：【被審物是什麼、要用在哪、錯了會怎樣】
被審物：【絕對路徑清單；要看差異或舊版，先存成檔案（如 git diff main > c:/Claude/Invest/tmp/【子目錄】/x.diff）再給路徑】
審查面向：【正確性 / 規則互打 / 路徑與名稱真偽 / 邊界情況 /【任務特定面向】】
立場：你的任務是找出問題，不是確認沒問題。每個面向至少主動嘗試反駁一次。
限制：唯讀。不得修改任何檔案，不得執行專案程式，不得執行會寫入檔案、資料庫或對外發送的指令。
驗收：每個 finding 附 位置（檔案:行號）+ 為什麼是問題 + 建議修法；逐面向回報「查過什麼、發現 N 項」，不可整體一句「沒問題」帶過
回報：依嚴重度排序（會壞 > 會誤導）；只列會讓人做錯或結果出錯的問題（拿不準的也列，標「不確定」），略過文字風格與偏好；「可改進」另列在最後，最多 3 項；沒有 finding 的面向要說明查了什麼所以排除；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤【N】行，放不下時寫明省略了幾項
```

用 T5 時另外照做：

- 回報標「要實跑確認」的項目 → 主對話自己跑過才採用或排除（這種 agent 不能執行程式）。例：審查說某段輸入會讓解析出錯，先實際餵一次。
- 被審物引用 repo 的規則、schema 或資料 → 送使用者批准之前，至少有一輪對照 repo 原文：「被審物」列出那些原文的路徑，「審查面向」加一項「逐條對照原文」。只讀被審物文字的審查，收斂了也不代表設計是對的。例：分類起草計畫經 9 輪只讀文字的審查後批准，對照 repo 的審查才報出葉節點數算錯等問題（memory `project_classify_all`）。
- 被審物提到表或欄位 → 你先查好每個欄位實際有值的比例，把查詢與結果附進 prompt；「審查面向」加一項「對照附上的查詢；沒有資料的欄位、沒附查詢的欄位，都算缺口」。例：`listed_date` 全表是空的，第五輪審查才發現。
- 審查回報附了替換文字或程式碼 → 採用前當成新內容重查一次，不直接照抄。例：分類規則 r2 有部分文字照抄第一輪審查的建議，第二輪多出新的 A 級問題。

**範例**：
> 背景：制度檔剛改完，未來所有 session 都會依它行動，錯誤會被長期放大。
> 被審物：c:\Claude\Invest\CLAUDE.md、c:\Claude\Invest\.claude\rules\ 下各檔、c:\Claude\Invest\.claude\ref\ 下各檔。
> 審查面向：(1) 規則互相打架 (2) 檔案路徑是否真實存在、工具名與模型名在各檔的寫法是否一致 (3) 較弱的模型會誤讀的模糊語句 (4) 路由表有沒有斷鏈。
> 立場：你的任務是找出問題，不是確認沒問題。每個面向至少主動嘗試反駁一次。
> 限制：唯讀。不得修改任何檔案，不得執行專案程式，不得執行會寫入檔案、資料庫或對外發送的指令。
> 驗收：每個 finding 附 檔案:行號 + 為什麼是問題（會被怎麼誤讀、哪裡會做錯）+ 建議修法；四個面向逐一回報「查過什麼、發現 N 項」，不可整體一句「沒問題」帶過。
> 回報：依嚴重度排序（會壞 > 會誤導）；只列會讓人做錯或結果出錯的問題（拿不準的也列，標「不確定」），略過文字風格與偏好；「可改進」另列在最後，最多 3 項；沒有 finding 的面向要說明查了什麼所以排除；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤60 行，放不下時寫明省略了幾項。

## T6 驗收 read-back — `subagent_type: review-readonly`、`model: sonnet`、`effort: medium`（唯讀，自動授權）

```
請完整讀完下列檔案（不要只讀片段），逐條回答驗收清單。
檔案：【絕對路徑清單】
驗收清單：
1. 【可判定的條件，如「檔案存在且非空」「含有 X 節」「所有 markdown 連結指向的檔案都存在」「沒有出現字串 Y」】
2. 【…】
限制：唯讀，不得修改任何檔案，不得執行專案程式。
回報：每條一行「通過／不通過 — 證據（檔案:行號或原文片段）」；不通過的條目說明差在哪；有任何你覺得奇怪但不在清單上的地方，列在最後「清單外觀察」；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤【N】行，放不下時寫明省略了幾項；不通過的條目不可省，為此可超過上限
```

**範例**：
> 請完整讀完下列檔案（不要只讀片段），逐條回答驗收清單。
> 檔案：c:\Claude\Invest\.claude\rules\02_judgment.md、c:\Claude\Invest\.claude\ref\02_cases.md
> 驗收清單：
> 1. 02_judgment.md 是否有 Rubric 1 到 12，編號連續無缺？
> 2. 02_judgment.md 每個標 ★ 的 Rubric，在 02_cases.md 是否有同編號的節？
> 3. 02_judgment.md 內每個 markdown 連結指向的檔案是否存在？
> 限制：唯讀，不得修改任何檔案，不得執行專案程式。
> 回報：每條一行「通過／不通過 — 證據（檔案:行號或原文片段）」；不通過的條目說明差在哪；有任何你覺得奇怪但不在清單上的地方，列在最後「清單外觀察」；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤20 行，放不下時寫明省略了幾項；不通過的條目不可省，為此可超過上限。

## T7 多答案評審（誠實條款第 2 步）— `subagent_type: review-readonly`、`model: opus`、`effort: high`（唯讀，自動授權）

先各自獨立產出 2–3 個答案（分別派 fresh agent，彼此看不到對方），再派一個評審：

```
背景：【要決定什麼；決定錯了的代價】
候選答案：【A／B／C 的全文或檔案路徑；不要標示哪個是誰寫的、哪個是原方案】
評審標準：【依重要性排序的 3–5 條可判定標準】
限制：唯讀，不得執行專案程式。
回報：每個候選對每條標準的評語（一句話）＋排名＋「若我必須反對第一名，最強的理由是什麼」；若標準不足以分出高下，明說「無法區分」而不是硬選；不確定處明確標注；報告全文放在最後一則回覆，總長 ≤【N】行，放不下時寫明省略了幾項
```
