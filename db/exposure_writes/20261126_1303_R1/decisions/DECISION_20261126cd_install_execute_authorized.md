# 2026-11-26 fast-lane gate v1: install and execute 1303 R1, stop before the git commit, by the user, verbatim

接著做

install 加 execute，停在 commit 前 (Recommended)

## Scope as recorded (not part of the verbatim text)

- The first line is the user's reply after the rehearsal report was shown; because it did not say how far to go, the
  main session asked, and the second line is the option the user picked. Both are recorded verbatim.
- Approved rehearsal report: C:/Claude/Invest/tmp/fastlane_runs/20261126_1303_R1/report_rehearse.json,
  sha256 739b18fbd33bdef2730ee7047182b3fa8a7f792279ef85b7d393d50ae7acade7 (status rehearsed, 1 new row,
  diff_sha256 79fa6c4577f84370f6b65c5880bb4b45f6233c70b62c40ae7cd93b01756080a6; the new row equals the package row
  lane2_1303_R1/package.json on all 15 fields: 1303 M1 Minor 聚酯纖維, weight_pct 13.950 computed by the gate).
- What it authorizes, as offered: build the install/execute config (the rehearsal config plus approved_report,
  approved_report_sha256 and this file as new_decisions; pins unchanged), check it offline, run
  `fastlane_gate.py install <config>` (the repo's db/industry_data.py becomes the candidate, sha256 17078fa5…, one line
  added), confirm the repo file, check again offline, then run `fastlane_gate.py execute <config>` once, which commits
  the one row to tw.company_industry_exposure and writes the write record db/exposure_writes/20261126_1303_R1/.
- Stop before the git commit and show the write record and the list of files to commit. Until that commit: no checkout,
  stash, hard reset or git clean of db/industry_data.py or db/exposure_writes/, and no seed or db.verify run.
- Not authorized by this ruling: git commit or push, uninstall, a second execute attempt after a stop (to be asked),
  any other DB write.
