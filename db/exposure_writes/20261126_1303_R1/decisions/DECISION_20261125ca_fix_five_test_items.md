# 2026-11-25 fast-lane gate v1: fix the five test-evidence items, then freeze, by the user, verbatim

五項一次修完再凍結

## Scope as recorded (not part of the verbatim text)

- Asked after the test-only round (fix7: gate sha 7185868577c55aea… unchanged; selftest 252/0; mutation 162/162,
  95 of 95, both rerun by the main session; VS Code did not stall) and its fresh review, which found no false pass
  but five evidence-quality items:
  - D-1: the "restore early" mutation also turns the finally into pass, so handler pollution fails many unrelated
    cases; isolate it (restore early, keep the finally).
  - D-2: 236f sends SIGINT only on the first closing line; the second line, the final flush and the fallback emits
    are covered only by reading the code.
  - I-1: 236f and 236g do not assert the handler at entry; a polluted entry could make them pass falsely.
  - I-2: 231e checks that stdout carries a complete report but not its content.
  - I-3: 235a/235b prove the descriptor was swapped, not that it now points at devnull; 235a lacks the private-fd
    check; FlushFails is built outside the try.
- Options offered: (1) freeze now, tests later (recommended); (2) fix the first three, then freeze; (3) fix all five,
  then freeze. Ruling: option (3).
- Within the approved plan's step 4 (findings are fixed in the test files only; fastlane_gate.py is not changed).
- Not authorized by this ruling: any change to fastlane_gate.py, any gate command, DB connection or write, repo
  change, commit, rehearse.
