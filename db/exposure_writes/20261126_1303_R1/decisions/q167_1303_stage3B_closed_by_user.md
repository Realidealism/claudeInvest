# q167 (2026-11-10/11) 1303 Stage 3B diff verified and Stage 3B closed; 3C not authorized; by the user, verbatim

# q167｜1303 Stage 3B 差異檔核對及結案裁定



Stage 3B 結案

Stage 3C 未授權



我已依你貼出的 `industry_data.diff` 全文，逐段核對三個 hunk、新增 tuple 欄位、候選內容及 q165、q166 的限制。本次差異檔核對通過；Stage 3B 可以結案。

# q167｜1303 其他四組營收線：Stage 3B 差異檔核對及結案裁定

## 一、裁定結論

接受本次貼出的 `industry_data.diff` 作為 Stage 3B 候選差異檔。

Stage 3B 結案。結案範圍僅包括候選資料列、候選證據文字及 `industry_data.py` 的候選 unified diff；不代表差異已套用至正式檔案，也不代表任何 DB 寫入已獲授權。

Stage 3C 仍未授權。不得因 Stage 3B 結案而執行差異套用、seed、sync、fill_weight 或任何 DB 寫入。

## 二、差異檔逐項核對

### 1. 三個 hunk 的位置與範圍

三個新增位置均符合 q165 授權的目標節點區塊及相鄰列格式範圍：

- K2：新增於 K1-01 前，為 K2 區塊末列。
- J4-01：新增於 J2 前，為 J4-01 區塊末列。
- M1：新增於 M2 前，為 M1 區塊末列。

每個 hunk 均呈現兩行既有列上下文及區塊結尾／下一節點 key。新增列位於區塊結尾之前，未見新增其他公司列、刪除既有列或修改上下文列。

差異檔的上下文及新增列內容符合你說明的換行呈現方式。正式套用時必須保留原檔 CRLF；本次 LF 差異檔不構成變更原檔換行格式的授權。

### 2. R2：K2

新增 tuple 為七欄，欄位排列與本案授權的 seed tuple 格式相符：

- 公司名稱：南亞
- role：Major
- weight_item：八條核可營收線
- evidence_kind：annual_report_table
- evidence：年報營收線、產品歸屬、未證實線及 R020④ 理由
- exposure_type：Direct
- weight_status：Too_Coarse

八個 weight_item 名稱與 q159、q165 核可內容一致：

`軟質膠布 + 膠乳皮 + 硬質膠布 + PU合成皮 + 塑膠門窗 + 硬質管 + BOPP膜 + 聚酯薄膜`

證據文字將八條線列入追溯紀錄，但明確排除未證實的「其他」及未單列產品；沒有把八條線加總當作節點權重或下限。`weight_pct=NULL`、`Too_Coarse`、`Major` 的處理符合 q159、q160、q165。

**R2 新增列通過。**

### 3. R3：J4-01

新增 tuple 為七欄，包含：

- 公司名稱：南亞
- role：Major
- weight_item：可塑劑及硬化劑
- evidence_kind：annual_report_table
- evidence：年報營收線、產品本體歸屬、終端用途不改變產品本體的理由，以及未證實線處理
- exposure_type：Direct
- weight_status：Too_Coarse

產品歸屬與 q159 D10、D7 裁定一致；沒有將硬化劑因電子材料用途改列至 B1-03，也沒有把本線解讀為跨節點混合線。

`weight_pct=NULL`、`Too_Coarse`、`Major` 符合核可內容。

**R3 新增列通過。**

### 4. R1：M1

新增 tuple 為六欄，未附加 `weight_status` 欄位；符合 q165 對六欄 tuple 表示方式的授權。

新增內容為：

- 公司名稱：南亞
- role：Minor
- weight_item：聚酯纖維
- evidence_kind：annual_report_table
- evidence：13.95% 年報營收線、聚酯絲及聚酯棉產品歸屬、聚酯粒僅為 MX-CLUE 的限制
- exposure_type：Direct

產品歸屬及不把聚酯粒推定為本線組成的處理符合 q159 D1。

但 q166 已將「回填前 role=Minor、weight_pct=NULL」列為 Stage 3C 前置阻斷事項。本次差異檔並未解決該問題：

- 13.95% 仍只是依 `pct_effective=pct` 且全域 gate 通過時的預期結果，不是已驗證的 fill_weight 輸出。
- 不得把預期 13.95% 當成已確認權重。
- 不得擅自將 q159 核可的 Minor 改為 Major。
- 若 Stage 3C 無法安全取得與核可判定一致的 13.95%，R1 必須停止寫入，不得以推測或人工補值排除阻斷。

**R1 的候選 tuple 通過；其 Stage 3C 寫入仍受上述阻斷條件限制。**

## 三、q165 授權範圍與 q166 保留事項

1. 本次 diff 只呈現三筆新增列，沒有呈現對原有列的修改或刪除。
2. 本次核對不追認先前未獲授權的六行「南亞」既有 seed 列節點 key、欄數及 role 比較。
3. 「南亞」字串只作候選 seed 名稱；Stage 3C 若獲另行授權，仍須驗證三筆新增列實際對應的 stock_id 均為 1303。
4. 本次不將先前未追認的 seed 比較結果當成正式一致性結論。
5. id743 仍依 q160、q165、q166 延後處理，不納入本次三筆新增列，也不得建立本次寫入批次。
6. 既有 id354、357、362、368、2730 不因本次 diff 改動。
7. 不建立丙二酚、酜酸酐或玻纖絲的新列。

## 四、Stage 3B 結案界線

Stage 3B 的候選資料列及差異檔交付完成，並經本次文字核對，故予以結案。

本次沒有授權或執行：

- 將 diff 套用至 `db/industry_data.py` 正式檔案。
- 修改正式 repo 檔案或建立 commit。
- seed、sync、fill_weight、backfill 或其他 DB 操作。
- 任何 Exposure 寫入、更新或刪除。
- id743 更新。
- Core 或 `core_reassessment` 寫入。
- Stage 3C 的任何步驟。

**Stage 3C 必須另行提出具體執行方案並取得明確授權。** 尤其 R1 的 Minor／NULL 權重阻斷、三筆新增列的 stock_id 對應、R2/R3 `Too_Coarse` 狀態及 fill_weight 全表重設與全域 shared-line gate，均須在任何相關寫入前依授權逐項處理。

本裁定只核可 Stage 3B 候選差異檔，不構成 Stage 3C 授權。

補充一點：你提供的 SHA256 與第三版記錄的前 16 碼一致，我將它視為你提供的檔案身分紀錄；我沒有本機檔案可供重新計算完整雜湊。這不影響以上對你貼出的差異內容所作的核對。

結論：Stage 3B 結案；正式檔案未授權修改，Stage 3C 未授權。
