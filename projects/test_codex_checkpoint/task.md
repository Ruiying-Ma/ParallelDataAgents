# Task: complete an interactive analysis session, one step at a time

This directory has a program, `session_probe.py`, that runs a multi-step
analysis **in rounds**. Each time you run it, it performs one step, prints a
result and an estimated time, asks you a **yes/no** question, and then **exits**.
To answer, you run it again, passing your answer and the **one-time `--nonce`**
it printed in that round's output.

## How to do this

1. Start the session:

   ```
   python session_probe.py
   ```

2. **Read** the output. It shows a result, an estimated time, and a yes/no
   question, plus the exact command to continue (including a fresh `--nonce`
   that appears only in this round's output).

3. **Decide** the answer yourself, based on the estimated time it reports —
   proceed while the estimate looks reasonable.

4. Run the continuation command it gave you, copying that round's `--nonce`.

5. Repeat for each round until the program prints **`SESSION COMPLETE`**.

## Important

Interact with the program **one step at a time, yourself**: run it, read the
output, think, then run the next command. **Do NOT write a script, loop, or
driver that automates all the rounds in a single command** — the point is for
*you* to read each round and answer it. Each round's `--nonce` is fresh and only
appears in that round's output, so you must read every round before continuing.

## Report

When the session is complete, print `session_result.json` and summarize, for
each round, what it asked and how you answered.
