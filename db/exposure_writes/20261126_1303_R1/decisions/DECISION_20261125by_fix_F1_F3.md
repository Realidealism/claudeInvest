# 2026-11-25 fast-lane gate v1: fix F1-F3 of review round 3, by the user, verbatim

修 F1–F3，再談剩下四項 (Recommended)

## Scope as recorded (not part of the verbatim text)

- Asked after review round 3 of the rewrite (gate sha 6d09bbd5…; selftest 247/0; implementer's mutation 151/151,
  84 of 84; VS Code did not stall during the mutation runs in C:/Claude/Invest_scratch). Round 3 found no
  "breaks" item: round 2's #1-#4 closed, #5 only a theoretical remainder. Two "misleads" and five "could improve".
- The three asked about (all gate changes, none affecting data safety):
  - F1 (misleads, present since I-4): write_record's fallback prints the report and GIT_REMINDER but no line saying
    the write record could not be written; the only explanation is the GateStop text, which cli prints to stdout
    only. Test 237's stdout stand-in lets that one line through, which the real path does not.
  - F2 (misleads, since fix3): cli prints GATE STOP / GATE ERROR with a bare print to stdout only; with a dead
    stdout the message is lost and the exit status can become 120. Worst for outcome 4 (COMMIT OUTCOME UNKNOWN).
  - F3 (could improve, introduced in fix5): restoring a previous SIGINT handler of None raises TypeError in the
    finally and replaces the real outcome.
- Options offered: (1) fix F1-F3, then discuss the remaining four (recommended); (2) freeze 6d09bbd5 and list F1-F7
  as known limits; (3) fix all seven at once. Ruling: option (1).
- Remaining for later: F4 (stamp() in a try), F6 (print a line when Ctrl-C is being ignored; runbook), F5 and F7
  (tests only).
- Not authorized by this ruling: any gate command, DB connection or write, repo change, commit, rehearse.
