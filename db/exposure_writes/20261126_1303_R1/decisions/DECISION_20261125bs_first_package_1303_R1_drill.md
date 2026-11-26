# 2026-11-25 fast-lane gate v1: first package and drill, by the user, verbatim

1

## Scope as recorded (not part of the verbatim text)

- Asked after the br fixes were done (selftest 222/0, mutation check 127/127, both rerun by the main session).
- The option the reply picks, as offered: first package = 1303 R1, and the drill is authorized (recommended). In order:
  - draft the 1303 R1 literal write package from the tuple q167 passed (Minor, 聚酯纖維, node M1,
    annual_report_table);
  - write the protect-list file as ruled in bo (node B3 with its children; 1303's six revenue lines; companies 1605,
    1608, 4943, 6205, 3363, 3017, 2353);
  - paste both, row by row, to the user;
  - generate the drill config with gate/build_drill_config.py;
  - run `fastlane_gate.py drill` once against the production database: READ ONLY transaction asserted at start and
    end, queries only, rollback; it writes only its own report_drill.json under the new gate/drill/<timestamp>/.
- This settles D-2 of FASTLANE_GATE_V1_NONCORE.md section 9.
- Not authorized by this ruling: rehearse, install, execute, uninstall; any DB write; any repo change; commit;
  rerunning the drill after a failure (report first); the remaining could-improve items I-1..I-9.
- q167's conditions on R1 still hold: the weight must be the gate's computed fill_weight output equal to 13.950, not the
  expected value; role stays Minor; if 13.950 cannot be obtained safely, R1 stops.
