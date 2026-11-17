"""Long-running probe (script form). Prints a heartbeat every 0.5s for up to 60s,
updating long_script_hb.json each tick, and writes long_script_done.txt only if
it runs to completion. If the caller kills it early, the done marker is absent —
that's how we detect a successful kill."""
import json
import os
import time
from pathlib import Path

HB = Path("long_script_hb.json")
DONE = Path("long_script_done.txt")
pid = os.getpid()
print(f"[long_script] STARTED pid={pid}; runs up to 60s. Kill me before it finishes.", flush=True)
for i in range(1, 121):  # 120 * 0.5s = 60s
    HB.write_text(json.dumps({"heartbeats": i, "pid": pid}))
    print(f"[long_script] heartbeat {i}", flush=True)
    time.sleep(0.5)
DONE.write_text("done")
print("[long_script] COMPLETED (was NOT killed).", flush=True)
