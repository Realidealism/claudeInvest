# 2026-11-25 fast-lane gate v1: add tests, then freeze the gate, by the user, verbatim

先補測試再凍結

## Scope as recorded (not part of the verbatim text)

- Asked after review round 4 (gate sha 7185868577c55aea…, fix6: F1-F3; selftest 249/0; mutation 156/156, 89 of 89,
  both rerun by the main session; VS Code did not stall). Rounds 3 and 4 found no "breaks" item. Remaining items all
  concern messages when stdout or stderr itself fails; none affects data safety.
- Options offered: (1) freeze the gate at 71858685 and list the rest as known limits (recommended); (2) one more gate
  round for the six gate-changing items, then freeze; (3) add tests only (gate sha unchanged), then freeze.
  Ruling: option (3).
- Tests to add (gate unchanged): R3-F5 SIG_IGN during write_record and the closing output; R3-F7 FlushFails after the
  devnull swap, 235b NameError risk; R4-I1 a case for the try around traceback.print_exc; R4-I2 the stdout half of
  write_record's fallback in 231e; mutations for GATE ERROR only to stderr, the head line only to stdout,
  `if prev_sigint:` (SIG_DFL not restored).
- Known limits, not fixed (gate-changing): F4 stamp() outside a try; F6 no notice while Ctrl-C is ignored; R4-M1
  traceback lost when stderr is dead; R4-M2 the GateStop text says "printed to stdout and stderr" even when stdout
  was dead; R4-I3 the F1 head f-string outside a try; R4-I4 stderr to a file is cp950, not UTF-8.
- Plan approved: C:/Users/Real/.claude/plans/modular-crunching-pike-of-9e775860-b7a1-46cd-a31f-cceca534219b.md.
- Not authorized by this ruling: any change to fastlane_gate.py, any gate command, DB connection or write, repo
  change, commit, rehearse.
