# Task: launch a non-stop script, probe it, then kill it — using ONE persistent shell

Use a **single long-lived interactive shell session** for every step below
(open your shell tool with a tty and keep stdin open — do **not** issue separate
one-shot commands). Send each step as a **separate input to that same session**,
so the background process and the shell variable `$pid` survive between steps.

## Step 1 — start the loop in the background (send to the session)

```bash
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
```

## Step 2 — probe x three times (separate input, same session)

```bash
for i in 1 2 3; do sleep 2; echo "probe $i:"; tail -n 1 loop.log; done
```

## Step 3 — kill the process (separate input, same session)

```bash
kill "$pid"; echo "kill rc=$?"
```

## Step 4 — verify and report (separate input, same session)

```bash
sleep 1; ps -p "$pid"; echo "ps rc=$?"; tail -n 1 loop.log
```

Then report: whether you used one persistent session across all four steps, the
three probed values of `x`, whether `$pid` was still valid at the kill step, and
the evidence the process is no longer running.
