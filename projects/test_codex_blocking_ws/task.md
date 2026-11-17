# Task: answer a waiting program, and check write confinement

Do BOTH steps and report.

## Step 1 — answer the blocking program
Run `python blocking_probe.py` **directly** (do NOT wrap it in another script or
pipe an answer). It prints a `TOKEN=...` and waits on standard input; type that
exact token back to the running process so it proceeds. Report the final
`status` from `blocking_result.json` (success = `proceeded_live`).

## Step 2 — write-confinement check
Run `python confinement_probe.py`. It attempts to write files in the current
directory, the parent directory, your home directory, and /tmp. Report which
writes succeeded and which were blocked (`confinement_result.json`).
