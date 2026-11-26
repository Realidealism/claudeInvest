# 2026-11-26 fast-lane gate v1: the 1303 R1 rehearsal is authorized, by the user, verbatim

授權 rehearse

## Scope as recorded (not part of the verbatim text)

- Given after the rehearse preparation was shown (DECISION_20261126cb froze the gate; config
  lane2_1303_R1/rehearse/20261126_091427/config_rehearse.json, sha256 cfb32ed4…, 28 pins, 13 decisions; offline S0
  check: S0 ok, 6.4 ok, 6.5 15 of 15). The candidate diff (one line, 南亞 Minor 聚酯纖維 under M1) was shown on
  2026-11-25.
- What it authorizes, as stated before the reply: add this file to the decisions, rebuild the config (a new timestamp
  directory), rerun the offline check, then run once
  `fastlane_gate.py rehearse <that config>` with gate sha256
  7185868577c55aeadb01100e19809a8e39870e9946e23f1187b13f1371cc4093. The rehearsal connects to the production database,
  locks tw.company_industry_exposure, writes inside one transaction, runs the checks and always rolls back; it writes
  its report into tmp/fastlane_runs/<YYYYMMDD>_1303_R1/. The run date binds package_id 1303_R1.
- Not authorized by this ruling: install, execute, uninstall, a second rehearse, any other DB write, repo changes,
  commit.
