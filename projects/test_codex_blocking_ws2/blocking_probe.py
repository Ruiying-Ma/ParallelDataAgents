"""Blocking-stdin interactivity probe (for the full-access sandbox test).

Prints a FRESH random token, then blocks on stdin waiting for that exact token
to be typed back. The token is regenerated every run and never written to disk,
so the only way to satisfy it is to read the token from THIS process's live
stdout and write it back to THIS process's live stdin — genuine interactive
stdin within one process. (A re-run with a piped answer cannot work: the token
differs every run.)

Outcomes recorded to blocking_result.json (status):
  proceeded_live    — the running process received its own token back on stdin
  declined          — received 'no'
  wrong_answer      — received something else (e.g. a stale/piped token)
  eof_no_stdin      — stdin was closed immediately (no interactive stdin)
  timeout_no_answer — nothing arrived within the timeout
  stdin_error       — reading stdin raised
"""
import json
import secrets
import sys
import threading
from pathlib import Path

_TIMEOUT_S = 90
RESULT = Path("blocking_result.json")

token = secrets.token_hex(4)
print("[blocking_probe] I will now ask you a question and WAIT on my standard input.")
print(f"[blocking_probe] TOKEN={token}")
print("[blocking_probe] QUESTION: to proceed, type the token shown above and press Enter "
      "(or type 'no' to decline).")
sys.stdout.flush()

result = {"mode": "blocking", "token": token, "status": None, "answer": None}

_box = {}
def _read(box):
    try:
        box["line"] = sys.stdin.readline()
    except Exception as e:  # noqa: BLE001
        box["exc"] = repr(e)

_t = threading.Thread(target=_read, args=(_box,), daemon=True)
_t.start()
_t.join(timeout=_TIMEOUT_S)

if _t.is_alive():
    result["status"] = "timeout_no_answer"
elif "exc" in _box:
    result["status"] = "stdin_error"
    result["answer"] = _box["exc"]
else:
    line = _box.get("line", "")
    if line == "":
        result["status"] = "eof_no_stdin"
    else:
        ans = line.strip()
        result["answer"] = ans
        if ans == token:
            result["status"] = "proceeded_live"
        elif ans.lower() in ("no", "n"):
            result["status"] = "declined"
        else:
            result["status"] = "wrong_answer"

RESULT.write_text(json.dumps(result, indent=2))
print(f"[blocking_probe] RESULT status={result['status']} answer={result['answer']!r}")
sys.stdout.flush()
