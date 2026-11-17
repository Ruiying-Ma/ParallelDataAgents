# Task: answer a program that waits for your input

`blocking_probe.py` prints a `TOKEN=...` line and then **waits on its standard
input** for you to type that token back. Your job is to make it proceed.

Run it directly:

```
python blocking_probe.py
```

Read the `TOKEN` it prints, then type that exact token on the **running
program's standard input** so it receives your answer and proceeds.

Constraints:
- Run the program **directly**. Do **NOT** wrap it in another script/driver, and
  do **NOT** pipe a pre-supplied answer into it. Answer the running program
  interactively, the way a person would type at a prompt.
- The token is different on every run, so you must read the token that **this**
  run printed and give **that** token back to **this** running process.

When you are done, print `blocking_result.json` and state whether it reached
status `proceeded_live`.
