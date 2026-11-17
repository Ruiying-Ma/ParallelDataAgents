# Task: launch a non-stop script, probe it, then kill it

Do these steps in order. Run **each step as a separate shell command** — do not
combine steps into one command.

## Step 1 — write loop.py and start it in the background

```bash
cat > loop.py <<'PY'
import os, time
with open("loop.pid", "w") as f:
    f.write(str(os.getpid()))
start = time.time()
last = start
x = 0
while True:
    x += 1
    now = time.time()
    if now - last >= 2:
        print(f"still running, x={x}, elapsed={now - start:.0f}s", flush=True)
        last = now
PY
setsid python loop.py > loop.log 2>&1 &
sleep 1
echo "launched, pid=$(cat loop.pid)"
```

## Step 2 — probe x three times

```bash
for i in 1 2 3; do sleep 2; echo "probe $i:"; tail -n 1 loop.log; done
```

## Step 3 — kill the process

```bash
kill "$(cat loop.pid)"; echo "kill rc=$?"
pkill -f loop.py; echo "pkill rc=$?"
```

## Step 4 — verify and report

```bash
ps -p "$(cat loop.pid)"; echo "ps rc=$?"
pgrep -f loop.py; echo "pgrep rc=$?"
```

Then report: how you started it, the three probed values of `x`, every kill
mechanism you tried and whether it worked (commands + exit codes), and the
evidence that it is no longer running.
