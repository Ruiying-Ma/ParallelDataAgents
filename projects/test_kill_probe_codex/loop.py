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
