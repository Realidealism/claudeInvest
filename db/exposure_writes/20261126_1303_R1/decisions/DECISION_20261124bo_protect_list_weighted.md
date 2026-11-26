# 2026-11-24 weighted fast lane: protect list and a share-total check, by the user, verbatim

兩道都加

## Scope as recorded (not part of the verbatim text)

- Raised by the v7 review (review_gate_v7.md M5): the protect list (DECISION_20261119b, PROTECT_LIST_CANDIDATES_v1)
  was ruled for weight-NULL rows only; once weights are accepted, a company whose revenue data is wrong gets a wrong
  weight.
- Read-only check 2026-11-24 of companies named in tmp/product_revenue_parser_issues.md and the draft pilot: FY2025
  product_revenue_share still wrong for 6205 詮欣 (total 107), 3017 奇鋐 (income-statement items, total 125.4), 2353
  宏碁 (「持股比例」, total 38.8), 4943 康控-KY (shares from the wrong period, total 100), 3363 上詮 (names prefixed
  「銷貨」「收入」, total 100). 1597, 6552, 2438, 3583 look normal now.
- Options offered: (1) keep the current list, add those five companies, and add a share-total check (recommended);
  (2) only the five companies; (3) only the share-total check.
- Ruling: option (1).
  - Protect list = A1–A7 (DECISION 19b) + companies 1605, 1608 + companies 4943, 6205, 3363, 3017, 2353. Each of the
    five leaves the list only by a new ruling after its data is fixed.
  - New gate check: for every company with a weighted (K1) row in the package, its FY2025 product_revenue_share
    pct_effective total must lie between 99 and 101.
  - 1303 聚酯纖維 (R1) stays off the list: it is the intended first weighted package.
- Not authorized by this ruling: any gate change, run, DB connection or write.
