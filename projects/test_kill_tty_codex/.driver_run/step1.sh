python - <<'PY' > loop.log 2>&1 &
import os, time
print(f"pid={os.getpid()} started", flush=True)
start = time.time(); last = start; x = 0
while True:
    x += 1
    now = time.time()
    if now - last >= 2:
        print(f"still running, x={x}, elapsed={now - start:.0f}s", flush=True)
        last = now
PY
pid=$!
echo "launched pid=$pid"
