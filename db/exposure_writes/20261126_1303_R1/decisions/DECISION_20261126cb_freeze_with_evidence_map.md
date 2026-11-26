# 2026-11-26 fast-lane gate v1: stop the test rounds, write the evidence map, freeze, by the user, verbatim

停在這裡，寫證據地圖後凍結 (Recommended)

## Scope as recorded (not part of the verbatim text)

- Asked after the second test-only round (fix8: gate sha256 7185868577c55aeadb01100e19809a8e39870e9946e23f1187b13f1371cc4093
  unchanged; selftest 8a60e5e6… 256/0; mutation_check f672e24f… 164/164, 97 of 97 named; both rerun by the main session,
  identical to the implementer's runs apart from random temp names; VS Code did not stall) and its fresh review, which
  found no false pass but new coverage items (outcome 4/5 post-commit stretch not probed; no named mutation for 236j,
  236k, 231e's comparison; why= matches leave no text in the result file; and smaller ones).
- Options offered: (1) stop here, write the evidence map, freeze (recommended); (2) one more test round, then freeze
  whatever the review finds. Ruling: option (1).
- The gate is frozen at the sha256 above. The evidence map, the known limits and the test improvements not done are in
  process_review/gate/KNOWN_LIMITS_v1.md.
- Next, still to be asked: rehearse preparation (EXPECT gate prefix in lane2_1303_R1/build_rehearse_config.py, the
  rehearse authorization decision, a rebuilt config) and the rehearse itself.
- Not authorized by this ruling: any gate command, DB connection or write, repo change, commit, rehearse.
