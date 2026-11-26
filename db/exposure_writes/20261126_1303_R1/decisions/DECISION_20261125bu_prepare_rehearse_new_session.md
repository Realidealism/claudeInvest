# 2026-11-25 fast-lane gate v1: prepare the 1303 R1 rehearsal in a new session, by the user, verbatim

1

## Scope as recorded (not part of the verbatim text)

- Asked after the bt fixes were verified (selftest 231/0, mutation 136/136, 69 of 69 named; both rerun by the main
  session) and after VS Code restarted its extensions several times in this long session.
- The option the reply picks, as offered: in a new session, prepare the rehearsal and stop before running it:
  - build the candidate seed file: the repo's db/industry_data.py with the R1 line added as the last row of the M1
    block, CRLF kept;
  - build the rehearse config;
  - paste the candidate diff to the user line by line.
- The rehearsal itself needs its own authorization after the user has seen the diff. It locks the exposure table,
  writes, runs the 34 checks and always rolls back. The date it runs on binds package_id 1303_R1; a rehearsal on
  another day needs a new id.
- I-2 (exit codes) and I-7 (thin evidence when a post-commit report cannot be written) are to be fixed before execute,
  not before rehearse.
- Not authorized by this ruling: running rehearse, install, execute or uninstall; any DB connection or write; any repo
  change (the candidate seed file stays under tmp/); commit.
