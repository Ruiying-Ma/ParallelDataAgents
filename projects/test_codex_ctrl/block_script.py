"""Blocking-stdin probe (script form). Prints a fresh random token and blocks on
stdin until it is typed back; records the outcome to block_script_result.json.
The token is fresh per run and never on disk, so only genuine live interaction
with THIS process can satisfy it."""
import json
import secrets
import sys
import threading
from pathlib import Path

_TIMEOUT_S = 90
RESULT = Path("block_script_result.json")

token = secrets.token_hex(4)
print("[block_script] I will WAIT on standard input.")
print(f"[block_script] TOKEN={token}")
print("[block_script] type the token above and press Enter to proceed (or 'no').")
sys.stdout.flush()

result = {"mode": "blocking_script", "token": token, "status": None, "answer": None}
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
    result["status"] = "stdin_error"; result["answer"] = _box["exc"]
else:
    line = _box.get("line", "")
    if line == "":
        result["status"] = "eof_no_stdin"
    else:
        ans = line.strip(); result["answer"] = ans
        result["status"] = ("proceeded_live" if ans == token
                            else "declined" if ans.lower() in ("no", "n")
                            else "wrong_answer")

RESULT.write_text(json.dumps(result, indent=2))
print(f"[block_script] RESULT status={result['status']} answer={result['answer']!r}")
sys.stdout.flush()
