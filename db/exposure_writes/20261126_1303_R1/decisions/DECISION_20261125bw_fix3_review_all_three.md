# 2026-11-25 fast-lane gate v1: fix all three findings of the I-2/I-7 fix review, by the user, verbatim

三項一起修

## Scope as recorded (not part of the verbatim text)

- Asked after the I-2/I-7 fix (gate sha 200b9fcc…; selftest 240/0; mutation 140/140, 73 of 73) had a fresh opus
  review. Options offered: (1) fix B-1 and M-1, record M-2 as a known gap (recommended); (2) fix all three;
  (3) fix B-1 only. Ruling: option (2).
- The three findings:
  - B-1: with stdout buffered (a pipe or a file), print in execute's closing lines does not raise; the flush at
    interpreter exit fails and turns sys.exit(0) into exit status 120. Reproduced by the main session with a
    standalone one-liner (120); flushing inside the guard and pointing fd 1 at devnull on failure gives 0.
  - M-1: 234a/234b check substrings only; a truncated report would pass.
  - M-2 (pre-existing): after the commit, stamp() and close_quietly(conn) are not covered for BaseException
    (FASTLANE_GATE_V1_NONCORE.md section 6.6 asks for the whole stretch); a KeyboardInterrupt there leaves no write
    record and no unknown report.
- Done as in the approved plan's step 5 (findings fixed by the implementation agent, verified by the main session,
  reviewed again). The four could-improve items of that review come after these three.
- Not authorized by this ruling: any gate command, DB connection or write, repo change, commit, rehearse.
