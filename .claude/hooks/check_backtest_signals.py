"""PreToolUse hook: enforce signal_backtest protocol.

Blocks Bash and PowerShell commands invoking `signal_backtest --signals` that:
- Don't include all 8 required signals, OR
- Use --workers < 16

Escape hatch: end the command with the comment `# --ad-hoc` to bypass.
Do not pass it as an argument: signal_backtest rejects unknown flags.
"""
import json
import sys
import re

REQUIRED = {"pick", "touch", "buy", "sell", "buy_flee", "sell_flee",
            "unified_long", "unified_short"}
MIN_WORKERS = 16


def main():
    sys.stdin.reconfigure(encoding="utf-8")   # default here is cp950
    sys.stderr.reconfigure(encoding="utf-8")
    try:
        data = json.load(sys.stdin)
    except Exception:
        sys.exit(0)

    if data.get("tool_name") not in ("Bash", "PowerShell"):
        sys.exit(0)

    cmd = (data.get("tool_input") or {}).get("command", "") or ""

    if "signal_backtest" not in cmd or "--signals" not in cmd:
        sys.exit(0)

    if "--ad-hoc" in cmd:
        sys.exit(0)

    sig_m = re.search(r'--signals[\s=]+["\']?([\w,]+)', cmd)
    signals = set(sig_m.group(1).split(",")) if sig_m else set()
    missing = REQUIRED - signals

    workers_m = re.search(r'--workers[\s=]+["\']?(\d+)', cmd)
    workers = int(workers_m.group(1)) if workers_m else 1

    errors = []
    if missing:
        errors.append(
            f"signal_backtest 必須含 8 訊號，缺：{','.join(sorted(missing))}"
        )
    if workers < MIN_WORKERS:
        errors.append(
            f"signal_backtest --workers 必須 >= {MIN_WORKERS}（當前 {workers}）"
        )

    if errors:
        msg = "\n".join(errors) + "\n（要繞過此檢查，在指令最後加註解 # --ad-hoc；不要當成參數傳給程式）"
        print(msg, file=sys.stderr)
        sys.exit(2)

    sys.exit(0)


if __name__ == "__main__":
    main()
