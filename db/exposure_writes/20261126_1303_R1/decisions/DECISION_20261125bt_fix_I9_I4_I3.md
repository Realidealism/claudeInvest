# 2026-11-25 fast-lane gate v1: three more fixes before rehearse, by the user, verbatim

補這三項再談 rehearse

## Scope as recorded (not part of the verbatim text)

- Asked after the drill of 2026-11-25 (gate/drill/20261125_095418/report_drill.json: 0 conditions that would stop a
  rehearsal). Options offered: (1) fix these three, then discuss rehearse (recommended); (2) go straight to rehearse;
  (3) stop here. Ruling: option (1).
- The three items, from review_gate_v1_code.md:
  - I-9: the selftest fixture gives 1303 a current M1 row, so the real R1 shape (a new K1 row for 1303 on M1) has
    never run; make the fixture use another node and cover that shape;
  - I-4: add a case and a mutation for each of five untested guards: check_approval's package_id match, the S3b
    target id set, the K2 outcome, the S4 new-id equality, the write record's re-hash after copy;
  - I-3: add a case that fails when write_new's "x" mode becomes an overwriting mode, and a mutation for it.
- As stated with the option: done by the original implementation agent, changing only the selftest and the mutation
  check under gate/; fastlane_gate.py stays as it is; the main session reruns both itself afterwards. This ruling is
  the consent to that dispatch.
- Not authorized by this ruling: any DB connection, any gate command (drill, rehearse, install, execute, uninstall),
  any change to fastlane_gate.py or build_drill_config.py, repo changes, commit; the other could-improve items
  (I-1, I-2, I-5..I-8); rehearse itself.
