"""Usage guard: act on the 5-hour usage limit before it cuts the work off.

Three modes, one per entry in .claude/settings.json:
    post       PostToolUse, every tool. At save_at and stop_at it tells the
               caller, once per level, session (or agent) and 5-hour window:
               the main conversation gets the handoff steps, a subagent is told
               to save, then to stop and report.
    pre-agent  PreToolUse, Agent. Denies a dispatch above the tier for the
               current usage. Agents of every session on this machine count,
               because they share one limit. Where the tier is 0, a prompt that
               starts with ASKED may still start the only running agent; such an
               agent is told to save and wrap up, never to stop.
    watch      PostToolUse, Agent and SendMessage, asyncRewake. Polls while its session has
               running agents and exits 2 at stop_at, which wakes an idle main
               conversation. Exits 0 when no agent is left. The newest watcher
               of a session owns the lock file; an older one sees that the
               file is no longer its own and ends, so a leftover from a closed
               window cannot keep a resumed session without a watcher.

Numbers are in usage_guard.json next to this file. The percentage comes from
cux: ~/.cux/runtime/usage-cache.json, for the account in activeSlot of
~/.cux/state.json. A cache older than the refresh interval is renewed with
`cux usage refresh`; attempts are spaced by the same interval.

Fail-open: if the usage is unknown or anything here breaks, the tool call goes
ahead. The user is told at most once an hour.

A subagent counts as running when its transcript changed within agent_idle_sec
and does not end in a report, a finished turn, an API error or an interrupt.

Known limits:
- PostToolUse does not run after a failed call; the next successful one checks.
- A SendMessage that resumes an agent is not limited.
- ASKED is written by the model; nothing here can check that the user did ask.
- A foreground agent gives the watcher nothing to do: the main conversation is
  inside that call, and the agent gets its own notices.
- One tool call of more than agent_idle_sec makes its agent look stopped.
- A dispatch that is allowed but never starts holds its place for reserve_sec.
- State is in tmp/usage_guard/state/ and can be deleted at any time; the cost is
  one repeated notice. log.jsonl there records the usage for tuning the tiers.
"""
import glob
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
STATE = os.path.join(REPO, "tmp", "usage_guard", "state")
HOME = os.path.expanduser("~")
HANDOFF = "C:/Users/Real/.claude/projects/c--Claude-Invest/memory/feedback_usage_handoff.md"
TIERS_DOC = "C:/Users/Real/.claude/projects/c--Claude-Invest/memory/feedback_max_three_agents.md"
ASKED = "[使用者要求]"  # first text of a dispatch prompt; when it may be used is in TIERS_DOC
TAIL_BYTES = 400_000


def load(path, tries=3):
    """Read JSON; retry shortly, because another process may be writing the file."""
    while True:
        tries -= 1
        try:
            with open(path, encoding="utf-8") as fh:
                return json.load(fh)
        except (ValueError, PermissionError):
            if tries <= 0:
                raise
            time.sleep(0.06)


def epoch(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def claim(path):
    """Create path; True only for the one process that created it."""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    try:
        os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
        return True
    except FileExistsError:
        return False


def touch(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a"):
        os.utime(path)


def age(path):
    try:
        return time.time() - os.path.getmtime(path)
    except OSError:
        return float("inf")


class Lock:
    """Best-effort lock file. After wait seconds the caller goes ahead without it."""

    def __init__(self, name, wait=2.0, stale=15.0):
        self.path, self.wait, self.stale = os.path.join(STATE, name), wait, stale
        self.held = False

    def __enter__(self):
        end = time.monotonic() + self.wait
        while True:
            try:
                self.held = claim(self.path)
            except PermissionError:  # Windows: the holder is deleting it right now
                self.held = False
            if self.held:
                return self
            if age(self.path) > self.stale and remove(self.path):
                continue
            if time.monotonic() >= end:
                return self
            time.sleep(0.05)

    def __exit__(self, *exc):
        if self.held:
            remove(self.path)


def remove(path):
    try:
        os.remove(path)
        return True
    except OSError:
        return False


def cached():
    """(used %, reset epoch or None, poll epoch, account) of the active account."""
    state = load(os.path.join(HOME, ".cux", "state.json"))
    account = state["accounts"][str(state["activeSlot"])]["orgUuid"]
    entry = load(os.path.join(HOME, ".cux", "runtime", "usage-cache.json"))[account]
    five = entry["five_hour"]
    reset = epoch(five["resets_at"]) if five.get("resets_at") else None
    return float(five["utilization"]), reset, epoch(entry["polled_at"]), account


def cux_exe():
    found = shutil.which("cux")
    if not found:
        return None
    exe = os.path.join(os.path.dirname(found), "node_modules", "@inulute", "cux", "bin", "cux.exe")
    return exe if os.path.exists(exe) else found


def refresh(interval, limit):
    """Run `cux usage refresh`, at most once per interval across all processes. True if it ran."""
    stamp = os.path.join(STATE, "refresh.stamp")
    with Lock("refresh.lock", wait=0) as lock:
        if not lock.held or age(stamp) < interval:
            return False
        touch(stamp)
        exe = cux_exe()
        if exe:
            subprocess.run([exe, "usage", "refresh"], timeout=limit, stdin=subprocess.DEVNULL,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                           creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        return True


def usage(cfg):
    """{'used', 'reset', 'account'}, or None when the usage is not known."""
    try:
        now = time.time()
        try:
            used, reset, polled, account = cached()
            interval = cfg["refresh_sec_high"] if used >= cfg["high_from"] else cfg["refresh_sec"]
            fresh = now - polled < interval and not (reset and reset <= now)
        except (OSError, ValueError, KeyError, TypeError):
            interval, fresh = cfg["refresh_sec_high"], False
        if not fresh:
            try:
                ran = refresh(interval, cfg["cux_timeout_sec"])
            except (OSError, subprocess.SubprocessError):
                ran = False
            used, reset, polled, account = cached()
            if ran:
                log({"used": used, "agents": len(running(cfg)), "account": account[:8]})
        if reset and reset <= now:
            return {"used": 0.0, "reset": None, "account": account}
        if now - polled > cfg["stale_sec"]:
            return None
        return {"used": used, "reset": reset, "account": account}
    except (OSError, ValueError, KeyError, TypeError):
        return None


def log(row):
    row = {"t": datetime.now(timezone.utc).isoformat(timespec="seconds"), **row}
    try:
        os.makedirs(STATE, exist_ok=True)
        with open(os.path.join(STATE, "log.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
    except OSError:
        pass


def finished(path):
    """True when the transcript ends in a report, a finished turn, an API error or an interrupt."""
    with open(path, "rb") as fh:
        fh.seek(0, os.SEEK_END)
        fh.seek(max(0, fh.tell() - TAIL_BYTES))
        lines = fh.read().splitlines()
    for raw in reversed(lines):
        try:
            row = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(row, dict):
            continue
        body = row.get("message") if isinstance(row.get("message"), dict) else {}
        blocks = body.get("content")
        if isinstance(blocks, str):
            blocks = [{"type": "text", "text": blocks}]
        blocks = [b for b in blocks or [] if isinstance(b, dict)]
        if row.get("type") == "user":
            if row.get("isMeta"):
                continue
            texts = [str(b.get("text", "")) for b in blocks if b.get("type") == "text"]
            if any(t.startswith("[Request interrupted") for t in texts):
                return True
            if texts:
                return False  # a new message for the agent that it has not answered yet
        elif row.get("type") == "assistant":
            if row.get("isApiErrorMessage") or body.get("stop_reason") in ("end_turn", "stop_sequence"):
                return True
            return any(b.get("name") == "SubagentHandback" for b in blocks)
    return False


def running(cfg, session="*"):
    """Transcripts of the agents that are running now."""
    out = []
    pattern = os.path.join(HOME, ".claude", "projects", "*", session, "subagents", "*.jsonl")
    for path in glob.glob(pattern):
        try:
            if age(path) < cfg["agent_idle_sec"] and not finished(path):
                out.append(path)
        except OSError:
            pass
    return out


def asked(path):
    """Was this agent dispatched with the user-request mark? None when its prompt cannot be read."""
    try:
        with open(path, encoding="utf-8") as fh:
            # Attachment rows can come first; the first user row is the dispatch prompt.
            body = next(r for r in map(json.loads, fh) if r["type"] == "user")["message"]["content"]
    except (OSError, ValueError, KeyError, TypeError, StopIteration):
        return None
    if isinstance(body, list):
        body = next((b.get("text") for b in body if isinstance(b, dict) and b.get("type") == "text"), "")
    return str(body).lstrip().startswith(ASKED)


def born(path):
    st = os.stat(path)
    return getattr(st, "st_birthtime", st.st_ctime)


def marker(use, who, level):
    # Reset times can differ by seconds between polls; the windows end on ten-minute marks.
    window = round(use["reset"] / 600) if use["reset"] else 0
    return os.path.join(STATE, "notified", f"{use['account'][:8]}_{window}", f"{who}_{level}")


def clock(use):
    return datetime.fromtimestamp(use["reset"]).strftime("%H:%M") if use["reset"] else "未知"


def text_for(level, use, cfg, session, is_agent):
    """State the user's standing rule; the reader decides from facts, not from bare orders."""
    head = f"[額度守門] 5 小時額度已用 {use['used']:.0f}%，{clock(use)} 重置。"
    whole = ("已經開始的寫入，能很快做完就做完；做不完就停住，寫明改到哪裡。"
             "不用 git checkout、restore、stash、reset 還原，工作樹有其他人還沒 commit 的修改。")
    if is_agent:
        saved = ("進度與已得到的結論要寫進檔案（產出檔有固定格式的，另存成同目錄的 .progress.md；"
                 "任務規定唯讀、或沒有寫檔工具的，改寫在回報裡）")
        if level == "save":
            return head + (f"使用者的規則：已用到 {cfg['save_at']}% 時，執行中的 agent {saved}，"
                           "然後照原範圍盡快收尾，不擴大範圍。")
        return head + (f"使用者的規則：已用到 {cfg['stop_at']}% 時，執行中的 agent 停止推進任務。{whole}"
                       f"還沒存檔的先存檔：{saved}。接著就回報：已完成什麼、未完成什麼、進度存在哪個檔案。")
    until = f"這項限制到 {clock(use)} 重置或換帳號為止，之後能不能派 agent 以派工當下的檢查結果為準。"
    if level == "save":
        return head + (
            f"使用者的規則：已用到 {cfg['save_at']}% 時不開新工作、不派 agent（使用者直接要求的除外，做法在 {TIERS_DOC}），手上這一步做到可以安全停下的地方，"
            f"進度寫進檔案。{whole}執行中的 agent 會各自收到存檔通知。已用到 {cfg['stop_at']}% 就準備交接，"
            f"步驟在 {HANDOFF}。{until}")
    own, keep = [], []
    for path in running(cfg, session):
        (keep if asked(path) else own).append(os.path.basename(path)[6:-6])
    agents = (f"本 session 還在跑的 agent：{'、'.join(own)}。它們要到下一次工具呼叫後才會收到存檔並回報的通知，"
              "所以先看產出檔、等它們回報；約 3 分鐘內沒有回報的（包括收到通知仍繼續做的），等它手上的寫入結束就用 TaskStop 停掉，並記下最後位置。"
              if own else "本 session 沒有需要停掉的 agent。")
    if keep:
        agents += f"使用者直接要求派的 agent 不要停，讓它做完：{'、'.join(keep)}。"
    return head + (
        f"使用者的規則：已用到 {cfg['stop_at']}% 時先停下準備交接，要不要繼續由使用者選。{whole}"
        f"先寫交接紀錄初稿，寫法在 {HANDOFF}（至少寫明已完成、未完成、下一步、待使用者裁決的事）。{agents}"
        "補完紀錄後，用 AskUserQuestion 讓使用者選：現在交接、做完手上這一步再交接、繼續做到用完。"
        f"選繼續的，只由主對話做，不派也不續跑 agent（使用者直接要求的除外，做法在 {TIERS_DOC}），每完成一步就更新交接紀錄；沒有明確選擇就當作現在交接。"
        f"交接時，最後回覆附上交接檔路徑與可直接貼到新 session 的開場文字，然後停下。{until}")


def level_of(use, cfg):
    if use["used"] >= cfg["stop_at"]:
        return "stop"
    return "save" if use["used"] >= cfg["save_at"] else None


def hourly(name, text):
    """{'systemMessage': text} for the user, at most once an hour per name."""
    path = os.path.join(STATE, name + ".stamp")
    if age(path) < 3600:
        return None
    touch(path)
    return {"systemMessage": text}


def unknown():
    return hourly("unknown", "額度守門：查不到 5 小時用量（cux 沒有回應或資料過舊），"
                             "這段期間不會提醒，也不限制 agent 數。")


def post(data, cfg):
    use = usage(cfg)
    if use is None:
        return unknown()
    level = level_of(use, cfg)
    if not level:
        return None
    agent = data.get("agent_id")
    session = data.get("session_id")
    who = f"{session}_{agent or 'main'}"
    if agent and level == "stop":
        found = glob.glob(os.path.join(HOME, ".claude", "projects", "*", session or "*", "subagents", f"agent-{agent}.jsonl"))
        known = [asked(p) for p in found]
        if any(known):
            level = "save"
        elif (not known or None in known) and claim(marker(use, who, "unsure")):
            return None  # transcript not written yet: look again at the next call, once
    mark = marker(use, who, level)
    if os.path.exists(mark):
        return None
    text = text_for(level, use, cfg, session, bool(agent))
    if not claim(mark):
        return None
    if level == "stop":
        claim(marker(use, who, "save"))
    return {"hookSpecificOutput": {"hookEventName": "PostToolUse", "additionalContext": text}}


def cap_for(used, cfg):
    return next((n for below, n in cfg["tiers"] if used < below), 0)


def pre_agent(data, cfg):
    use = usage(cfg)
    if use is None:
        return unknown()
    cap, now = cap_for(use["used"], cfg), time.time()
    if str((data.get("tool_input") or {}).get("prompt", "")).lstrip().startswith(ASKED):
        cap = max(cap, 1)
    book = os.path.join(STATE, "dispatch.json")
    with Lock("dispatch.lock"):
        try:
            booked = [t for t in load(book) if now - t < cfg["reserve_sec"]]
        except (OSError, ValueError, TypeError):
            booked = []
        active = running(cfg)
        # A dispatch allowed a moment ago has no transcript yet, so count it from the book.
        recent = glob.glob(os.path.join(HOME, ".claude", "projects", "*", "*", "subagents", "*.jsonl"))
        started = sum(1 for p in recent if booked and born(p) >= min(booked))
        waiting = max(0, len(booked) - started)
        count = len(active) + waiting
        if count < cap:
            os.makedirs(STATE, exist_ok=True)
            with open(book + ".tmp", "w", encoding="utf-8") as fh:
                json.dump(booked + [now], fh)
            os.replace(book + ".tmp", book)
            return None
    if cap and use["used"] >= cfg["save_at"]:
        advice = "使用者要求的這個，等執行中的結束後再派；不要停掉其他 session 的 agent，也不開新工作。"
    elif cap:
        advice = "可以等其中一個回報後再派；獨立驗收以外的步驟也可以自己做。"
    elif use["used"] < cfg["save_at"]:
        advice = "這個用量不再派新的 agent：獨立驗收以外的步驟自己做；需要獨立驗收的先標為未驗收，等額度重置後再派。"
    else:
        advice = ("已經到存檔階段：不派 agent、不開新工作，照額度守門的通知收尾。"
                  f"只有使用者直接要求派 agent 時可以派 1 個，做法在 {TIERS_DOC}。")
    return {"hookSpecificOutput": {
        "hookEventName": "PreToolUse", "permissionDecision": "deny",
        "permissionDecisionReason": (
            f"[額度守門] 5 小時額度已用 {use['used']:.0f}%（{clock(use)} 重置），此時最多同時 {cap} 個 agent，"
            f"這台電腦目前執行中 {len(active)} 個、剛核准還沒啟動 {waiting} 個。{advice}")}}


def watch(data, cfg):
    """Return the text that wakes the main conversation, or None to end quietly."""
    session = data.get("session_id")
    if not session or data.get("agent_id"):
        return None
    path, me = os.path.join(STATE, f"watch_{session}.lock"), uuid.uuid4().hex
    own_it(path, me)
    end, idle = time.monotonic() + cfg["watch_max_sec"], 0
    try:
        while time.monotonic() < end:
            time.sleep(cfg["watch_poll_sec"])
            now_owner = owner(path)
            if now_owner and now_owner != me:
                return None
            if not now_owner:  # unreadable or deleted: nobody took over, so stay
                own_it(path, me)
            idle = 0 if running(cfg, session) else idle + 1
            if idle >= 2:
                return None
            if idle:
                continue  # nothing to stop; a finished agent wakes the conversation by itself
            use = usage(cfg)
            if use and level_of(use, cfg) == "stop":
                if os.path.exists(marker(use, f"{session}_main", "stop")):
                    return None
                # No claim here: if nobody receives this, the next tool call still tells the conversation.
                return text_for("stop", use, cfg, session, False)
        return None
    finally:
        if owner(path) == me:
            remove(path)


def own_it(path, me):
    os.makedirs(STATE, exist_ok=True)
    try:
        with open(path, "w") as fh:
            fh.write(me)
    except OSError:
        pass  # tried again at the next poll


def owner(path):
    try:
        with open(path) as fh:
            return fh.read()
    except OSError:
        return None


def main():
    mode = sys.argv[1]
    data = json.loads(sys.stdin.buffer.read().decode("utf-8"))
    cfg = load(os.path.join(HERE, "usage_guard.json"))
    if mode == "watch":
        text = watch(data, cfg)
        if text:
            sys.stderr.buffer.write(text.encode("utf-8"))
            sys.stderr.buffer.flush()
            return 2
        return 0
    out = {"post": post, "pre-agent": pre_agent}[mode](data, cfg)
    emit(out)
    return 0


def emit(out):
    if out:
        sys.stdout.buffer.write((json.dumps(out, ensure_ascii=True) + "\n").encode("ascii"))
        sys.stdout.buffer.flush()


if __name__ == "__main__":
    try:
        code = main()
    except BaseException as exc:
        try:
            log({"error": f"{exc.__class__.__name__}: {exc}"})
            if sys.argv[1:] != ["watch"]:
                emit(hourly("broken", f"額度守門故障，暫時沒有作用：{exc.__class__.__name__}: {exc}"))
        except BaseException:
            pass
        code = 0
    os._exit(code)
