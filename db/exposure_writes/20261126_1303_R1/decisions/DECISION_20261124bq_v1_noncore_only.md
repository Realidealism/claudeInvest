# 2026-11-24 weighted fast lane: scope after review_gate_v9, by the user, verbatim

1

## Scope as recorded (not part of the verbatim text)

- Raised by the third review round (review_gate_v9.md: will break 1, will mislead 5, could improve 8; breaks 6 -> 3 -> 1).
  Per DECISION bp, a "will break" in that round meant no v10 and a scope decision by the user.
- The user first replied 「不擋」, which matched none of the three options (it repeats the verbatim text of DECISION bn).
  It was not taken as a choice; the options were asked again, and the user replied 「1」.
- Options offered:
  - (1) narrow to v1, recommended. The gate takes non-Core rows only (K1 weighted, K2 weight-NULL). Core rows for
    new companies move to v2, designed together with the drafting-dossier tool. Without Core rows, new companies and
    history-only companies always stop, so the git query and the tree-hash binding are not needed in v1; the break
    and 6 other items fall away. The remaining 7 items (report times, execute retry file names, revenue_rows
    precondition, .gitattributes check, check-ignore exit codes, post-commit exceptions, package_id reuse) are folded
    into v1. The route then is implementation, tests and code review, with no further prose review round.
    Implementation still needs separate authorization.
  - (2) keep the full scope and apply the review's fixes.
  - (3) pause.
- Ruling: option (1).
- Consequences stated with the option:
  - 1303 R1 can be the earliest real-DB write.
  - The 13 drafting candidates wait for v2.
  - D-1 (new company without a Core) is moot in v1, because v1 takes no Core rows and stops every company that has
    no current row.
- Not authorized by this ruling: any gate change, run, DB connection, repo change or write.
