# 2026-11-25 fast-lane gate v1: fix I-2 and I-7 before the 1303 R1 rehearsal, by the user, verbatim

先修 I-2、I-7 再 rehearse (Recommended)

## Scope as recorded (not part of the verbatim text)

- Asked after the bu preparation was done and verified (lane2_1303_R1/: candidate seed file sha 17078fa5…, config
  rehearse/20261125_142852/config_rehearse.json sha dc2ae4fc…; gate S0 offline ok, 6.5 8/8; fresh read-back 9/9).
- The question as offered: execute's check_approval requires the config's pins, the gate's own hash included, to equal
  the approved rehearsal's (fastlane_gate.py:477, 432), and a package_id is rehearsed once (:554). I-7, and the out()
  half of I-2, change fastlane_gate.py, so a rehearsal before the fix could not be used for execute and would use up
  1303_R1. Options: (1) fix I-2 and I-7 first, rerun selftest and mutation, rebuild the config (candidate unchanged),
  then rehearse 1303_R1 once (recommended); (2) rehearse now as a practice run, then a new package_id after the fix.
  Ruling: option (1). This replaces bu's "I-2 and I-7 before execute, not before rehearse".
- Consequences: config 20261125_142852 is not to be used; after the fix, build_rehearse_config.py's EXPECT gate prefix
  is updated to the fixed, reviewed gate and the config is rebuilt with the rehearse authorization decision added.
- Not authorized by this ruling: the fix itself (how and by whom it is done still needs a plan and consent), any gate
  command, any DB connection or write, repo changes, commit, rehearse.
