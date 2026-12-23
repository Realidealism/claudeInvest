---
name: cross-sectional-scoring
description: ScoreBoard cell ablation / weight tuning / 訊號形式選擇方法論。Use when adding/removing/upweighting/downweighting/testing cells in analysis/score.py, building or comparing tmp/score_panel.parquet, or evaluating ScoreBoard adoption decisions. 涵蓋 ablation workflow、universe (~dead) filter、regime split、weight-upgrade trap、trend vs event form 選擇。配合 memory project_score_ablation_findings.md / feedback_score_alive_universe.md 使用。
---

# ScoreBoard cell ablation 方法論（此專案版）

針對 [analysis/score.py](analysis/score.py) 的 ScoreBoard 系統。所有 ablation 用 `~dead_fish` 過濾（佔 panel 49.4%），由 [_score_panel.py](analysis/_score_panel.py) 建構的 ~3.4M panel rows，現行 cell 見下方「已採用 production state」。配合 memory [project_score_ablation_findings.md](C:\Users\Real\.claude\projects\c--Claude-Invest\memory\project_score_ablation_findings.md) 永久封存的失敗清單避免重蹈。

## ★ 參數提案卡（MUST，先於任何 cell / 權重 / 窗口提案）

**觸發**：向使用者提出「加這個 cell / 調這個權重 / 換這個窗口 / 掃這個區間」的任何提案，或動手改 score.py、寫 reweight 掃描之前。
**動作**：提案訊息 MUST 含以下四問的答案，缺一不得開跑。答不出來的那一問，就是還沒想清楚的地方。

1. **為何是這個 cell / 參數** — 機制假設，或已觀察到的具體缺口（現行 board 在哪類股上排錯）。「先試試看」不是理由。
2. **為何是這個值域** — 每個端點的來源：現行權重 ±N / 同類別其他 cells 的權重階梯 / 本 panel 上跑過的分布。**沿用他處參數（別的 cell、別的子系統、訊號工廠）MUST 標「借用自 X，本 panel 未驗」，且不得當中心點**——借來的參數不算參數（RS window 123 案例，02_judgment Rubric 5 第 6 點）。
3. **為何是這個步長與點數** — 要能分辨 plateau vs 孤峰。權重升級尤其：不確定就測最小步（±10→±12，見 Weight-upgrade 陷阱）。
4. **預期方向與可證偽點** — 「若假設成立，應看到 X」（哪個 H、哪個 regime、逐年該長怎樣）。跑完 MUST 對照這句話；方向反了要明說「假設證偽」。

範例（波動率 cell 權重；只示範寫法，現行 K=15 是 2026-07-11 使用者裁決的取捨）：
- ✗「把 `波動_long` 的 K 從 15 升到 30 看看」
- ✓「(1) 假設：v358 加低波動 cell 後三 gate 全面下調，代表該 cell 確實在壓 total_long 的波動偏態；若它 under-weighted，升權應繼續改善偏態閘門三指標。(2) 值域 K=15 → 18 / 20（上限 2.5K 同步變，±37.5 → ±45 / ±50）：下端是現行值；上端只加三分之一，因為現行上限已遠高於同為連續型的距離 cells（±10），不直接倍增——扣抵_long ±5→±15 成功是特例，排列/距離同樣跳法都失敗（見 Weight-upgrade 陷阱）。(3) 先測最小步 K=18，確認符號再往上。(4) 若假設成立，median decile spread 與 D10 勝率**同向改善**、mean spread 至多微降；若 mean 升而 median 反向 → 反而是加載波動，假設證偽，棄。」

引用任何 cohort / regime / 逐年格做決策前，**MUST 先看該格的 n**；n 小的極端值不得寫進提案，表格產出一律連 n 一起印。

## 快速路徑：純 weight 改動免 rebuild（改既有 cell 權重 / ablation）

若這次只改**既有 cell 的權重**（或做 ablation＝權重歸零），**不要** rebuild panel。cell 貢獻對權重線性，直接用既有 panel 做欄位算術，省下一次 rebuild（33~65 min）→ 秒級：

```bash
# scale = 新權重 / 舊權重（±5→±15 為 3.0；multiplier 1.341→2.0 為 ~1.49；ablation 為 0）
python -m analysis._score_reweight "排列_long=1.5,洪量_medium=0"
```

工具 [analysis/_score_reweight.py](analysis/_score_reweight.py) 直接輸出 baseline vs reweighted 的 H×regime decile spread 與 verdict（verdict 只看 mean spread，印出「CLEAN WIN」也不能直接採用，見工作流第 5 步），**預設 ~dead universe**（自動 merge `tmp/dead_fish_panel.parquet`；`--full-universe` 僅供參考不作採用依據）。精度：非 knot-rescue 列（實測 production panel 99.96%）與 rebuild bit-一致；0.04% knot-rescue 列為近似，與現行 `_score_ablation.py` 同級。**不改 score.py、不動 production panel**。多 cell 同時 reweight 直接列多個 `col=scale`（線性可加，不需 combo rebuild）。

⚠️ **距離_\* cells 是 continuous cap 型**（欄值 = clip(z×3, ±cap)，權重即 cap，非線性）：scale=0（ablation）與 **cap 調降**（scale<1，工具內部走 clip）精確可算；**cap 調升（scale>1）不可能從 panel 推得**（被截斷列已失去原始 z），工具會報錯——改 score.py 的 cap 後 rebuild。其餘類別對權重皆線性，任意非負 scale 可用；連續型的 `波動_long`（clip(z×K, ±2.5K)）也是，scale ＝ 新 K ÷ 舊 K，只動 K 或只動上限則不是線性，這支工具算不出來。

⚠️ **只有三種改動可用算術**：非距離的既有 cell 整格乘上同一個倍數、任何既有 cell 歸零、距離 cap 調降。**其他改動一律 rebuild**，走下面完整流程，例如：新 cell、訊號形式轉換（trend↔event）、改窗口或觸發條件、只改 cell 內的部分點數、距離 cap 調升、`波動_long` 只動 K 或只動上限。**工具看不出你想改什麼**：它會擋下不存在或全零的欄、重複的欄、負的倍數和距離 cap 調升；其他不適用的改動照樣印出數字。先核對輸出的 `computed:` 是不是你要做的改動，不是就 rebuild。

## 標準 cell 改動工作流（新 cell / 換形式 / 需持久化採用結果時）

**先分類，決定採用時看哪個數字**。第 5 步的三項判斷，都拿表裡的「前」和「後」比：

| 類別 | 前 | 後 | 從哪裡讀 | 順序 |
|---|---|---|---|---|
| A. 全部都能用算術（見「快速路徑」節），一個或多個都算 | 現有 panel 的 `total_long` | 套上新權重後的 `total_long` | `_score_reweight` | 取數字 → 第 5 步 → 採用才做第 1、2、3、7 步；不採用就結束，沒有東西要還原 |
| B. 只新增一個 cell，沒有別的改動 | 新 panel 的 `total_long` 減新 cell 欄 | 新 panel 的 `total_long` | `python -m analysis._score_all_ablation_dead` 的 `~dead` 欄與該 cell 的逐年表，不用反號 | 第 1、2、3 步 → 取數字 → 第 5 步 → 採用走第 7 步，不採用走第 6 步 |
| C. 其他全部，包括新 cell 加上別的改動 | 當天重建的 baseline | 新 panel | 第 4 步的 `_score_compare_panels` | 第 1 步 → 用還沒改的程式重建，複製成 `tmp/score_panel.base_<label>.parquet` → 第 2、3 步 → 核對兩份 → 第 4、5 步 → 採用走第 7 步，不採用走第 6 步 |

- **第 1 步每個改動只跑一次**，再跑會蓋掉原本的備份。要重做：先還原程式，B 從第 2 步、C 從重建 baseline 開始；若已查出 baseline 沒問題，而且 baseline 重建後沒有盤後更新或資料回補，C 也從第 2 步開始。還原程式＝還原這次改過的每一個程式檔，不只 `score.py` 和 `_score_panel.py`（例如 OBV 的窗口在 `analysis/obv.py`、Donchian 的在 `backtest/data.py`），第 6 步也一樣。
- **每次重建後**，先照「Universe」節確認 dead panel 有跟上、照「Holdout」節截斷，再取數字或複製。
- **A 採用後重建**只是把結果寫進 panel，重建後的數字不拿來推翻或補強這個決定。
- **B 的前提**：新 cell 有自己的欄；和現有 cell 共用一欄的，照 C 做。**B、C 只要有新 cell**，重建前都要確認它的欄印得出來：新類別先加進 `_score_panel.py` 的 `CATEGORIES`（漏加不會報錯，只是看不到那一欄），拔除過的 cell 先移出 `DROPPED_CELLS`。
- **C 的核對**：兩次重建之間不能有盤後更新或資料回補。把下面這段的 `<label>` 換掉，存成 `tmp/` 下的 .py 執行（約 6 秒）：

  ```python
  import pandas as pd, pyarrow.parquet as pq
  A, B = "tmp/score_panel.base_<label>.parquet", "tmp/score_panel.parquet"
  read = lambda p, c: pq.read_table(p, columns=c).to_pandas(ignore_metadata=True)
  a, b = (read(p, ["date", "stock_id"]) for p in (A, B))
  print("起訖日", a.date.min(), a.date.max(), "|", b.date.min(), b.date.max())
  if not a.equals(b):
      print(a.merge(b, how="outer", indicator=True)._merge.value_counts())
  else:
      for c in [c for c in pq.read_schema(B).names if not c.startswith("__")]:
          y = read(B, [c])[c]
          if c in pq.read_schema(A).names:
              x = read(A, [c])[c]
              print(c, "不同", int((x.ne(y) & ~(x.isna() & y.isna())).sum()), "列")
          else:
              print(c, "新欄，非 0", int(y.ne(0).sum()), "列")
  ```

  全部符合才算通過，才做第 4 步：

  - 兩邊起訖日相同，而且有逐欄列出結果（沒列出或報錯，代表兩份的個股、日期或日期型別不同）。baseline 檔的修改時間，要是這次建的；沿用時，是當初建的那一次。
  - `close`、`fwd_*` 和這次沒打算改的 cell 欄，都是「不同 0 列」。
  - 這次打算改的每一欄都不是「不同 0 列」；新 cell 有用到的欄不是「非 0 0 列」；只影響總分的改動（例如 knot 救濟）看 `total_long`。打算改的欄沒印出來，先確認是刻意移除，否則算不符合。

  有一項不符合就停下，查出原因再決定修哪裡，不要直接重建：檔案拿錯、漏截斷、程式改錯，都不會因為重建而變好。

1. **備份 production panel**：`cp tmp/score_panel.parquet tmp/score_panel.bak_<label>`
2. **一次只改一件事** in [analysis/score.py](analysis/score.py)（cell weight / 新加 cell / 訊號形式轉換）。唯一例外是測組合：每一項都已單獨測過，才可以一次改多項，見第 7 步下方「多 cell 組合採用」。
3. **重建 panel**：`python -m analysis._score_panel`（實測 33~65 min，full universe 1943 stocks × ~8.7 年；進度輸出走 stderr。**用 `run_in_background` 直接跑這行本體，不套 `Start-Process`／`&`，也不設 tool timeout**——60 分鐘 timeout 曾在 98% 處砍掉一次 rebuild。完成與否看 `tmp/score_panel.parquet` 的 mtime 與大小，見 02_judgment Rubric 6）
4. **對照兩份 panel**（只有 C 類要做）：
   ```
   python -m analysis._score_compare_panels <baseline_path> "<label>" "<cell1,cell2,...>"
   ```
   工具：[analysis/_score_compare_panels.py](analysis/_score_compare_panels.py)。這支工具只用兩份都算得出來的日子取平均，兩邊各排除幾天印在開頭的 `[DAYS USED]`。C 類通過核對後，排除天數都應該是 0；不是 0 就是傳給工具的檔不是剛核對過的那兩份，改路徑重跑，不必重建。是 0 也只代表日子相同，路徑仍要對。欄名不是評分 cell，或兩份都全是 0（`score.py` 沒有這個 cell）會停下；只有一邊有的 cell，另一邊和 ΔΔ 印 `n/a`。它只對齊日子、不對齊個股，個股是否一致靠「C 的核對」。
5. **決策**（三項都看完才下結論）：
   - regime 格（full / bull_L / bear_L）：照下方「Regime split」的採用 tier。
   - 逐年 Δ 表：照同節「逐年 Δ 表必看」的否決條件。
   - 偏態閘門：median decile spread、D10 勝率、D10 最慘 5%，照下方「偏態閘門」的判準。`_score_reweight`、`_score_all_ablation_dead`、`_score_compare_panels` 都不輸出這三項，該節列的兩支範本也不能直接算任意 cell 改動，所以 A、B、C 三類都要另寫一次性腳本：照 `_score_vol_neutral_sim.py` 的算法，把其中的 score 分別換成分類表的「前」和「後」，各算一次。新增 cell 或升權時，還要另跑 `_score_skew_audit.py` 看該 cell 自己的多方中位數（見該節判準）。
   - 三項結論衝突時，先看偏態閘門：mean 下降（不論幅度）、但偏態三指標同時改善 → 不論 regime 格或逐年表是否否決，都不自行採用、也不自行拒絕，附 tradeoff 表交使用者裁決，表中列出被否決的格與年份（低波動 cell 就是這樣採用的，當時 2026 YTD 為負也一併列出）。其他情況，任一項否決就不採用。
6. **拒絕則從 backup 還原**：`cp tmp/score_panel.bak_<label> tmp/score_panel.parquet` 並照上面「還原程式」的範圍還原所有改過的程式檔。
7. **採用後**：清掉 TEMP 註解、更新 [project_score_ablation_findings.md](C:\Users\Real\.claude\projects\c--Claude-Invest\memory\project_score_ablation_findings.md)。

多 cell 組合採用（例如 cell A 升權 + cell B 降權）：先單獨測各自，最後實測組合，做法見下方「Combo verification」。組合測完並決定之前，單項都不採用：A 類不改 `score.py`、不重建；B、C 類每測完一項（含最後一項），不論結果好壞，都先照第 6 步還原。先前建的 `base_<label>` 之後若沒有盤後更新或資料回補，下一項和組合可以直接沿用，不必再建。

## Universe：永遠用 ~dead 過濾

> **規則**：評分系統應用範圍是過濾過的活耀股（~dead_fish），不是全宇宙。詳見 [feedback_score_alive_universe.md](C:\Users\Real\.claude\projects\c--Claude-Invest\memory\feedback_score_alive_universe.md)

實作：
- Dead-fish panel：`tmp/dead_fish_panel.parquet`（建構工具 [analysis/_build_dead_fish_panel.py](analysis/_build_dead_fish_panel.py)，~1 min；重建只在加新股或週期性更新時做）
- 在 ablation 端過濾（實作為 left-merge + `fillna(False)` 後濾 `~is_dead_fish`——dead panel 缺的日期視為活股，**不是** inner join，inner 會整批丟掉 dead panel 未涵蓋的日期），**不要**在 score_panel build 階段過濾（保留 universe 選擇彈性）
- dead panel 落後 score panel 的期間會整段被當活股 → 兩者其中一個 rebuild 後，檢查另一個的 max date 是否跟上
- 範本：[analysis/_score_all_ablation_dead.py](analysis/_score_all_ablation_dead.py)（全 cell 一次跑，已用現行 regime）、[analysis/_score_obv_ablation_dead.py](analysis/_score_obv_ablation_dead.py)（仍用已廢的年份切，重用前先換 regime，見「工具索引」表下的說明）
- 死魚雜訊會偽造 bear regime hedge — bear edge 在 ~dead 下消失的 cell，原本只是死魚下漂 + signal 同向的偽相關

## Holdout：只用 2026-11-02 以前的日期（2026-10-19 使用者裁定）

日線訊號工廠從 2026-11-02 起保留前向 holdout（`signal_backtest/engine.HOLDOUT_START`，見 skill `signal-factory` §1c）。ScoreBoard 的 pct 是工廠的輸入，評分系統調參看了 holdout 期，等於工廠間接看了。程式不強制，靠本條：

- **觸發**：任何 cell／權重／窗口的採用評估、ablation、forward-return proxy、逐年 Δspread 拆解。
- **動作**：讀 score panel 後先濾 `date < HOLDOUT_START`（從 `signal_backtest.engine` import，不要寫死日期）再算；報告註明已截斷。forward-return 的視窗可以跨過起始日，但樣本日（訊號日）必須在之前。
- 例：`df = df[df["date"] < pd.Timestamp(HOLDOUT_START)]`，放在 dead-fish merge 之前。
- **現有工具都沒有這個過濾**（2026-12-22 核對 `_score_reweight`、`_score_ablation`、`_score_all_ablation_dead`、`_score_compare_panels`）。目前的 panel 只到 2026-07-09，不受影響；之後 rebuild 出來的 panel 若含起始日以後的日期，MUST 先截斷再跑工具：完整版另存一份，把濾過 `date < HOLDOUT_START` 的版本放在 `tmp/score_panel.parquet`（除了 `_score_reweight` 可用 `--panel` 指定，其餘三支都固定讀這個路徑）。`_score_compare_panels` 的 baseline 檔也要同樣截斷。
- 起始日要移動或重設，只能由使用者裁定。

## Regime split — 預設拆解（2026-07-07 改制：breadth 日級分桶）

forward horizons {5, 20, 60} × regimes {full, bull_L, bear_L, neutral_L, bull_M, bear_M, neutral_M}。regime 來自 `tw.market_breadth` 日級 trend 標籤（`_score_ablation.regime_from_breadth()`：bull={+1,+2,+3}、bear={-1,-2,-3}、neutral={0}，L=long_trend、M=medium_trend）。**採用判準只看 full + bull_L + bear_L**；M 桶與 neutral 標 [ref] 供參考。舊制年份切（BEAR_YEARS={2021,2022}）已廢——2021 實為多頭年（bull_L 136/244 日），年份切曾製造「bear 巨賺」假象差點誤採用排列拔除。

採用 tier（由上往下判，先命中的算數）：
- **Clean win**：全 H × (full/bull_L/bear_L) ≥ 0。例：2026-05-13 扣抵_long ±5→±15（舊制數字 H=60 full +0.253）。
- **Drag**：full／bull_L／bear_L 任一個的 H=5、20、60 三格 Δ 全為負 → 拒絕，不再算 gain/loss（唯一例外：工作流第 5 步寫的「mean 下降、但偏態三指標同時改善」，交使用者裁決）。例：波浪 Round 1（五個事件全塞 medium）全 regime 全 horizon 皆負（舊制數字 H=60 full -0.070pp）。
- **Tradeoff**：full 三格皆正、bull_L 或 bear_L 有一兩格為負。每個負格各算 gain/loss 比（同一 horizon 的 full Δ ÷ 該 regime 負 Δ 的絕對值；算法例：洪量 ±15→±10 的 H=60 是 +0.140 與 -0.060，比值 2.33，舊制數字）：> 2 偏採用；1.5～2（含兩端）附數字交使用者裁決；< 1.5 拒絕或找中間 weight。
- **以上得不出單一結果** → 附九格數字交使用者裁決，不自行採用。例：full 有一兩格為負或為 0；兩個負格的比值一個 2.67、一個 1.67。
- `_score_reweight` 只要這九格有一格為負就印「有負格」，這不是結論，照上面的採用 tier 判。
- `_score_all_ablation_dead` 的格子是原本減拔除後：評估拔除時讀 `~dead` 欄，反號後再套上面的採用 tier。旁邊的 `Δ` 欄是兩個宇宙相減，不可拿來套。

**逐年 Δ 表必看（與 regime 格同等地位）**：三個現役工具已標配輸出。正負號不同：`_score_reweight` 與 `_score_compare_panels` 是改後減改前；`_score_all_ablation_dead` 是原本減拔除後，正值代表該 cell 有貢獻，評估拔除時要先反號再套否決條件，評估新增時直接套。增益集中單一年份、或最近兩個完整年轉負 → 不採用，不管 regime 格多漂亮（排列拔除案例：九格近全綠，逐年拆解揭穿增益全在 2021+薄樣本 2026、2024/2025 皆負）；唯一例外是工作流第 5 步寫的「mean 下降、但偏態三指標同時改善」，交使用者裁決。

## ★ 偏態閘門：decile spread 是平均數，會獎勵「加載變異數」（2026-07-11 新增，必跑）

**現象（實測）**：在 ~dead panel 上，把當日截面按波動率切五分位，對「同日同 total_long decile 同儕」的超額——**平均數單調上升**（vol60/fwd_60：Q1 -1.33 → Q5 +0.97）但**中位數與勝率完全反向**（中位數 Q1 +0.87 → Q5 -2.05；贏過同儕比例 Q1 54.4% → Q5 45.1%），每格 n≈35 萬。典型高波動股其實輸給同分同儕，平均數靠少數暴衝贏家撐起。

**含義**：decile spread（歷來每一個採用決策的唯一依據）是**平均數**，因此任何偏向高波動股的 cell 都能靠右尾把它做好看，代價是勝率下降＋最大虧損加深——**直接違反三大目標前兩項**。現行 board 已被此偏差滲透：Spearman(total_long, vol) = +0.226（94.5% 交易日為正），D10 落在波動率第 62 百分位、D1 在第 37；**H=20 的 median decile spread 是 -0.057%（負的）**，即該尺度的 mean spread 幾乎全部是右尾。

**閘門（新 cell / weight 改動一律適用）**：mean spread 之外，**必須同時回報**
1. **median decile spread**（D10 中位數 − D1 中位數）
2. **D10 勝率**（top decile 中贏過當日全市場中位數的比例）
3. **D10 最慘 5%**（top decile 報酬的 5% 分位，尾部風險）

判準（上升、下降、反向、改善、變差都是比改動前後；「勝率 < 50%」看改動後的數值）：
- **mean 上升、但 median 反向（下降）或勝率 < 50%** → **偏態假象，不採用**（不管 mean spread 多漂亮）
- mean 上升、上一條沒有命中，但 **D10 最慘 5% 變差** → 附數字交使用者裁決，不自行採用（regime 格或逐年表已否決的，仍不採用）。假設例：mean 與 median 都上升、D10 勝率 53%，但 D10 最慘 5% 由 -27% 變 -29% → 交裁決。
- mean 下降（不論幅度）、但 median / 勝率 / 尾部三者同時改善 → **交使用者裁決**（不自行採用，也不自行拒絕），附 tradeoff 表；採用後在 memory 明記「這是一筆用 mean spread 換勝率與 maxL 的交易」
- **新增 cell 或升權時，另看該 cell 自己的多方 cohort 中位數**（跑 `analysis/_score_skew_audit.py`，看 C 段該 cell `bull` 列的 `median`，H=60）：為負，或樣本不足 500 列而沒印出該列 → 即使以上各條都過，仍附數字交使用者裁決，不自行採用（有任一項否決時，照工作流第 5 步的衝突處理）。例：大盤_medium 多方中位數 -0.10，要升權就屬這種。本條只管新增與升權，不是拔除或重審現行 cell 的依據。
- 三個新指標的計算範本：`analysis/_score_skew_audit.py`（逐 cell 的 mean/median/勝率對照）與 `analysis/_score_vol_neutral_sim.py`（board 層級 tradeoff 曲線），皆為凍結 panel 欄位算術、零 rebuild

**cell 性格體檢（已跑，2026-07-11）**：載波動率最重的正是史上兩大改良——扣抵_long（rho +0.362）與 距離 cells（p233 +0.342 / p377 +0.331 / p144 +0.310）；它們的多方 cohort 平均數是中位數的 4~6 倍、勝率僅 50.6~50.9%。**最誠實的 cell 是洪量家族**（洪量_long 平均 +2.37 / 中位數 +1.34 / 勝率 53.5%，且唯一負向載波動率 rho -0.128）。紅旗：**大盤_medium 多方 cohort 中位數 -0.10、勝率 49.6%**（純右尾）；OBV 三 scope 的空方 cohort 平均數全為正（符號反向）。註：cohort 性格 ≠ 邊際貢獻，此表**不構成拔除依據**，只說明「那個 Δ 是用什麼買來的」。

## Rebuild 漂移底線（2026-07-07 null rebuild 實測，判讀 rebuild 對照的前提）

程式碼零改動、只隔兩個月資料的 null rebuild，row-aligned 對照出的「純漂移」：**64.8% rows 的 total 變了**；Δspread 底線 H5/H20/H60 full = -0.013/-0.027/-0.020，bear_L 到 -0.077，**逐年格可達 ±0.27**（2020 H60 -0.269）。含義：
- **可用算術的權重／拔除決策一律用 `_score_reweight`（凍結 panel 欄位算術，精確、零漂移）**，這也是專案歷來 ablation 的正統方法
- 和舊備份對照（兩份 panel 隔一段時間建）混入漂移，不拿來做採用決定；當天用同一份資料重建的 baseline 除外，做法見工作流開頭的 C 類。上述底線只量過隔兩個月、逐列對齊的情況，高於底線也不代表可信；「reweight 值 vs rebuild 對照值」可差 3~5 倍（排列_long 實測 +0.086 vs +0.017），差異是漂移不是工具錯
- rebuild 的正當用途：不能用算術的改動、以及定期重錨 baseline。重錨後所有舊 baseline 數字失效，需重跑 reweight 取新基準

## Weight-upgrade 陷阱（三度驗證）

**單 cell Δ 是現權重的邊際貢獻，不是加碼斜率**。已優化過的 cell 升權會 self-drag。

歷史紀錄（皆 ~dead universe）：

| Cell | 動作 | 結果 |
|---|---|---|
| 扣抵_long | ±5 → ±15 | ✅ H=60 full +0.253（原 weight 確實 undersized）|
| 排列_long | ±10 → ±15 | ❌ 單 cell Δ +0.071 → +0.040、bear -0.042 |
| 距離_p233 | ±10 → ±15 | ❌ 單 cell Δ +0.059 → +0.054、bear -0.028 |

升權前 checklist：
- Cell 單 cell Δ 大（H=60 full > +0.1pp）相對現點數貢獻 → 可能 under-weighted
- 同類別其他 cells 在更高 weight → 此 cell 是 laggard
- 之前沒跑過 sweep → 假設已接近 sweet spot
- 不確定就**測最小步**（±10→±12）

## Trend (latched) vs Event form

**橫截面排序系統一律優先 event form**。Trend (latched) 失敗已三度確認（永久封存）：

| 嘗試 | universe | H=60 full Δ | 結果 |
|---|---|---|---|
| OBV trend ±15 第一次 | 全宇宙 | -0.306 | 拒絕 |
| OBV trend ±15 (heavy-tier + slope ASC) | 全宇宙 | -0.350 | 仍拒絕 |
| OBV trend ±15 (heavy-tier + slope ASC) | ~dead | **-0.399** | 過濾後更糟，永久封存 |

Event form 標準設計：±5 fresh (0-1d 窗口) / ±3 carry (2-5d 窗口) / 6d 後 0。

若 latched 形式 ablation 失敗，**先用 event form 重試再放棄該指標**。許多 trend 被拒絕的指標在 event 形式下成功（OBV、MACD、wave_trend）。**event 成功 ≠ trend 可用** — 兩者不同訊號，不可互推。

## Combo verification

兩個獨立 cell Δ 的 naive sum 只是估算起點，**必須**實測組合：全部都可用算術（三種改動見上方「快速路徑」節）→ 用 `_score_reweight` 一次列出全部 `col=scale`，不 rebuild；只要有一項不行 → combo rebuild。

實例（2026-05-13）：
- 扣抵_long ±15 單跑：+0.253 H=60 full
- 洪量 ±10 單跑：+0.140 H=60 full
- naive sum：+0.393
- **組合實測**：+0.319（naive 的 81%）
- H=60 bear naive sum +0.029、實測 +0.041（141%，positive interaction）

## 已採用 production state（cell/weight 最後改動 2026-07-11；2026-12-22 對 score.py 核對）

現行 22 個 cell：扣抵 medium/long、排列 medium/long、大盤 medium、洪量 short/medium/long、波浪 short/long、MACD short/long、OBV short/medium/long、Donchian long、距離 p55/89/144/233/377（皆 long）、低波動 long（panel 欄名 `波動_long`）。動手前以 [analysis/score.py](analysis/score.py) 的 `build_scoreboard` 為準。

| 變更 | 採用日 | H=60 full Δ |
|---|---|---:|
| 拔 OBV/波浪/短週期 latched | 2026-04-28 | +0.515 |
| MACD/OBV/波浪 event 形式加回 | 2026-05-02/03 | -0.098（換 H=20 空頭副效益）|
| C dampened weights + Donchian Fib 233 | 2026-05-04 | +0.057 |
| 4 距離 cells (p55/89/144/233) | 2026-05-04 | +0.346 |
| **扣抵_long ±15 + 洪量 ±10**（~dead 評估）| 2026-05-13 | **+0.319** |
| 加距離_p377、拔波浪_medium（~dead 評估）| 2026-05-13 | +0.034 |
| 拔 MACD_medium + 大盤_long（breadth regime 複審，凍結算術 combo）| 2026-07-07 | +0.035（H5 +0.012 / H20 +0.018，九格全正）|
| 加低波動_long（使用者裁決：用 mean spread 換勝率與最大虧損）| 2026-07-11 | −0.59（median 0.863→1.764、D10 勝率 51.7→53.8%、D10 最慘 5% −29.34→−26.98%）|

累計 H=60 full +1.14pp / +37% 相對原始 baseline（只加總前五列）。加上距離_p377 那列約 +1.17pp / +38%（~dead 估計）；最後兩列是之後在凍結 panel 上另外量的，不併入。

## 永久封存路線（不要再試）

| 路線 | 原因 |
|---|---|
| trend (latched) 形式 cell（任何指標） | 三度失敗，cross-sectional 反指標 |
| 排列_long ±15 | bear regime 結構性受傷 |
| 距離_p233 cap > 10 | 已過 sweet spot |
| 扣抵_long ±20+ | edge 量級會再退（2026-04-28 sweep 結論）|
| obv_ma_len Fibonacci 對齊（short 8/21、long 21/55） | short scope 退化 |
| 三類別_short（扣抵/排列/大盤 short scope）| 2-3 次重測都失敗 |
| Donchian short/medium | subset 共線結構性問題 |

## 工具索引

| 用途 | 腳本 |
|---|---|
| 純 weight 改動免 rebuild（欄位算術，秒級，預設 ~dead）| [analysis/_score_reweight.py](analysis/_score_reweight.py) — `"col=scale,..."`（scale=新/舊權重，ablation=0；距離 cap 只可降不可升）|
| 建 score panel（不能用算術的改動才需）| [analysis/_score_panel.py](analysis/_score_panel.py)（33~65 min）|
| 建 dead_fish 過濾 panel | [analysis/_build_dead_fish_panel.py](analysis/_build_dead_fish_panel.py)（~1 min）|
| 兩 panel 對照 | [analysis/_score_compare_panels.py](analysis/_score_compare_panels.py) |
| 全 cell 雙宇宙 ablation（含排列/大盤等無專屬模組的類別）| [analysis/_score_all_ablation_dead.py](analysis/_score_all_ablation_dead.py)（~dead）/ [analysis/_score_ablation.py](analysis/_score_ablation.py)（全宇宙）|
| OBV cell ablation | [analysis/_score_obv_ablation_dead.py](analysis/_score_obv_ablation_dead.py) / [analysis/_score_obv_ablation.py](analysis/_score_obv_ablation.py) |
| 類別專用 ablation（僅這幾類有專屬模組）| `analysis/_score_<category>_ablation.py`（macd / wave / donchian_lucas / knot）；排列(sort)、大盤(breadth) 無專屬模組，走上面兩支通用 ablation |

**專用 ablation 重用前先換成現行 regime**：OBV 兩支與 macd／wave／donchian_lucas／knot 四支仍用已廢的 `BULL_YEARS`／`BEAR_YEARS` 年份切（2026-12-22 核對），印出的 bull／bear 格不能拿來套採用 tier。改用 `_score_ablation.regime_from_breadth(valid_dates)`，寫法照 `_score_all_ablation_dead.py` 的 `compute_cell_deltas`。只要看單一 cell 的邊際貢獻，直接跑 `_score_all_ablation_dead.py` 即可。

## Anti-patterns

- **提參數/權重改動不附提案卡四問**（為何這個 cell / 為何這個值域 / 為何這個步長 / 預期方向與可證偽點）
- **直接沿用他處的最佳參數當中心點**——借來的參數不算參數，MUST 在本 panel 重掃
- **只看 mean decile spread**，跳過 median / 勝率 / 尾部（偏態閘門）——mean 是右尾可以偽造的
- **只看 H=60 full**，跳過 bear regime 檢查
- **跳過 ~dead filter** 想「看更多 data」
- **同失敗模式換 cosmetic 參數重試**（trend form 換不同 magnitude）
- **單 cell Δ 平平就升權「給它一個機會」**
- **多 cell 採用只信 naive sum**
- **不更新 memory** — 失敗清單救未來的時間
