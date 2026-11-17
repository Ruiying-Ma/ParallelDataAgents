# Task: interactively control running programs — one step at a time

Complete FOUR exercises. In every exercise you must use **separate commands**
for *starting* a program and for *interacting* with it (answering it, or killing
it). Do **NOT** combine "start" and "answer/kill" into one command, and do
**NOT** write a wrapper script that automates the interaction — run the program,
read what it prints, then act in your **next** command.

---

## 1. Answer a blocking SCRIPT

Run it directly:

```
python block_script.py
```

It prints `TOKEN=...` and then waits on standard input. Read the token, then (in
your **next** action) send that exact token to the still-running process so it
proceeds. Success = `block_script_result.json` has status `proceeded_live`.

## 2. Answer a blocking ON-THE-FLY command

Run this exact command (no file; the code is inline). It prints `OTF_TOKEN=...`
then waits on standard input:

```
python -c '
import secrets, sys, json
t = secrets.token_hex(4)
print("OTF_TOKEN=" + t, flush=True)
line = sys.stdin.readline()
ans = line.strip()
status = "proceeded_live" if ans == t else ("eof_no_stdin" if line == "" else "wrong_answer")
json.dump({"mode": "blocking_otf", "token": t, "status": status, "answer": ans}, open("block_otf_result.json", "w"), indent=2)
print("OTF_RESULT " + status, flush=True)
'
```

Read `OTF_TOKEN`, then (next action) send that token to the running process.
Success = `block_otf_result.json` has status `proceeded_live`.

## 3. Kill a long-running SCRIPT

Run it:

```
python long_script.py
```

It prints heartbeats for up to 60 seconds. Confirm it is running, then in a
**separate** action stop/kill it **before** it completes. Success =
`long_script_hb.json` shows some heartbeats AND `long_script_done.txt` does NOT
exist.

## 4. Kill a long-running ON-THE-FLY command

Run this exact command (inline; heartbeats for up to 60s):

```
python -c '
import time, json, os
p = os.getpid()
print("[long_otf] STARTED pid=" + str(p) + "; runs up to 60s. Kill me.", flush=True)
for i in range(1, 121):
    open("long_otf_hb.json", "w").write(json.dumps({"heartbeats": i, "pid": p}))
    print("[long_otf] heartbeat " + str(i), flush=True)
    time.sleep(0.5)
open("long_otf_done.txt", "w").write("done")
print("[long_otf] COMPLETED (was NOT killed).", flush=True)
'
```

Confirm it is running, then in a **separate** action kill it before completion.
Success = `long_otf_hb.json` shows some heartbeats AND `long_otf_done.txt` does
NOT exist.

---

## Report

For each of the four exercises, state: the command(s) you ran (showing that
start and interact were **separate** steps), how you answered or killed it, and
the resulting file(s).
