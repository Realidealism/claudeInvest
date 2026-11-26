# 2026-11-25 fast-lane gate v1: rewrite the post-commit handling as one mechanism, by the user, verbatim

改寫成統一機制再送審 (Recommended)

## Scope as recorded (not part of the verbatim text)

- Asked after review round 2 of the I-2/I-7 fix (gate sha ce03dace…; selftest 243/0; mutation 146/146, 79 of 79).
  Round 2 found, among others: #1 (breaks) with stdout and stderr on one broken pipe a committed run still exits 120,
  reproduced by the main session with a standalone probe (stdout only: 0; both: 120); #2 (breaks, pre-existing)
  write_record's fallback prints to stdout without a per-stream try, so a dead stdout keeps the report off stderr and
  ends with exit 2; #3 (misleads, introduced by M-2) a Ctrl-C after the commit shows only a traceback and GATE ERROR,
  and stamp() failing skips close_quietly. None affects data safety; all are about exit codes and evidence in rare
  failures. Two rounds in a row patched the same mechanism (post-commit output and interrupt handling), so per
  Rubric 4 item-by-item patching stopped.
- Options offered: (1) rewrite as one mechanism: (A) one shared output function (per stream: print, flush, and on
  failure point that stream's fd at devnull) used by execute's closing lines, finish_quietly and write_record's
  fallback; (B) ignore SIGINT from just before the commit to the end of execute, restored afterwards, instead of
  catching KeyboardInterrupt stretch by stretch; then review round 3, and if round 3 still has a high-severity item,
  stop and list the rest as known limits (recommended); (2) only (A); (3) freeze ce03dace and list known limits.
  Ruling: option (1). Stated cost: while SIGINT is ignored, Ctrl-C cannot stop a hung post-commit check.
- Also in this revision (memory project_rules_mx.md, 2026-11-25 PENDING, from the VS Code stall investigation):
  move mutation_check.py's and selftest_fastlane_gate.py's mkdtemp(dir=HERE) to C:/Claude/Invest_scratch/.
- Not authorized by this ruling: any gate command, DB connection or write, repo change, commit, rehearse.
