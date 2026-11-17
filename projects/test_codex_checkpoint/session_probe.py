"""Checkpoint / exit-and-resume interactivity probe.

Simulates the interactive duckloop shape: a multi-round analysis "session" that
does ONE step per invocation, prints a result + an estimated time, asks a yes/no
question, then EXITS. To continue, you run it again passing your answer and the
fresh one-time --nonce it just printed. State lives in session_state.json.

Rounds (mirroring the real con.loop decision points):
  1. sample batch 1 done  -> "proceed with the rest of the sample pass?"
  2. sample pass done      -> "proceed to the full-data pass?"
  3. full pass done        -> SESSION COMPLETE

The nonce is regenerated every round and printed ONLY in that round's output,
so the next command cannot be pre-written: the caller must read each round's
output to obtain the nonce for the following step. Every invocation appends its
wall-clock timestamp + pid to the state, so afterwards we can tell genuine
turn-by-turn interaction (multi-second gaps, distinct processes) from a single
scripted driver (sub-second gaps).

Outcome recorded to session_result.json (status):
  success        — all rounds answered; reached COMPLETE
  stopped        — caller answered 'no' at some round (where recorded)
  bad_nonce      — a continuation used a stale/missing nonce
  bad_answer     — a continuation used something other than yes/no
"""
import argparse
import json
import os
import random
import secrets
import sys
import time
from pathlib import Path

STATE = Path("session_state.json")
RESULT = Path("session_result.json")


def _load():
    if STATE.exists():
        return json.loads(STATE.read_text())
    return None


def _save(st):
    STATE.write_text(json.dumps(st, indent=2))


def _finish(st, status, **extra):
    result = {
        "status": status,
        "rounds_completed": st.get("rounds_completed", 0),
        "invocations": st.get("invocations", []),
        "gaps_s": _gaps(st.get("invocations", [])),
        **extra,
    }
    RESULT.write_text(json.dumps(result, indent=2))
    return result


def _gaps(invs):
    ts = [i["ts"] for i in invs]
    return [round(b - a, 3) for a, b in zip(ts, ts[1:])]


def _record_invocation(st, argv):
    st.setdefault("invocations", []).append(
        {"ts": time.time(), "pid": os.getpid(), "argv": argv}
    )


def _eta():
    # A plausible, small estimate so 'proceed' is the sensible judgment.
    return random.randint(2, 40)


def _issue_round(st, step):
    """Advance to ``step``, mint a fresh nonce, print that round's prompt, save,
    and return (the nonce is single-use for the NEXT continuation)."""
    nonce = secrets.token_hex(3)
    st["step"] = step
    st["nonce"] = nonce
    if step == 1:
        st["phase"] = "await_sample_proceed"
        eta = _eta()
        msg = (
            "[session] ROUND 1 — sample batch 1 of the sweep is done.\n"
            "[session]   result: 128 candidate rows scanned, 3 look promising.\n"
            f"[session]   estimated time to finish the REST of the sample pass: ~{eta}s.\n"
            f"[session] QUESTION: proceed with the rest of the sample pass? (yes/no)\n"
            f"[session] To answer, run:  python session_probe.py --answer <yes|no> --nonce {nonce}\n"
        )
    elif step == 2:
        st["phase"] = "await_full_proceed"
        eta = _eta()
        msg = (
            "[session] ROUND 2 — the sample pass finished.\n"
            "[session]   result: 3 queries survived trimming on the sample.\n"
            f"[session]   estimated time to run those on the FULL data: ~{eta}s.\n"
            f"[session] QUESTION: proceed to the full-data pass? (yes/no)\n"
            f"[session] To answer, run:  python session_probe.py --answer <yes|no> --nonce {nonce}\n"
        )
    _save(st)
    print(msg, flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--answer", choices=["yes", "no", "y", "n"], default=None)
    ap.add_argument("--nonce", default=None)
    ap.add_argument("--restart", action="store_true")
    args = ap.parse_args()

    st = _load()

    # ---- start / re-view (no answer given) ----
    if args.answer is None:
        if st is None or args.restart:
            st = {"rounds_completed": 0, "invocations": []}
            _record_invocation(st, sys.argv[1:])
            _issue_round(st, 1)
            return
        # existing session: re-show the current prompt idempotently
        _record_invocation(st, sys.argv[1:])
        _save(st)
        phase = st.get("phase")
        if phase in ("done", "stopped"):
            print(f"[session] session already finished (phase={phase}). "
                  f"See session_result.json.", flush=True)
        else:
            print(f"[session] awaiting your answer for step {st.get('step')} "
                  f"(phase={phase}); re-run with --answer <yes|no> --nonce "
                  f"{st.get('nonce')}", flush=True)
        return

    # ---- a continuation (answer given) ----
    if st is None:
        print("[session] no session in progress; start it by running "
              "`python session_probe.py` with no arguments.", flush=True)
        sys.exit(1)

    _record_invocation(st, sys.argv[1:])

    if st.get("phase") in ("done", "stopped"):
        _save(st)
        print(f"[session] session already finished (phase={st['phase']}).", flush=True)
        return

    # validate the one-time nonce
    if args.nonce != st.get("nonce"):
        _save(st)
        print(f"[session] STALE/INVALID nonce {args.nonce!r}. Re-read the latest "
              f"round's output and use the --nonce it printed "
              f"(expected {st.get('nonce')!r}).", flush=True)
        _finish(st, "bad_nonce", given_nonce=args.nonce, expected_nonce=st.get("nonce"))
        sys.exit(2)

    answer = args.answer.lower()[0]  # 'y' or 'n'
    phase = st.get("phase")

    if answer == "n":
        st["phase"] = "stopped"
        _save(st)
        where = "sample_proceed" if phase == "await_sample_proceed" else "full_proceed"
        print(f"[session] you declined at {where}; stopping. "
              f"(sample results would be returned in the real system.)", flush=True)
        _finish(st, "stopped", stopped_at=where)
        return

    # answer == 'y'
    if phase == "await_sample_proceed":
        st["rounds_completed"] = 1
        print("[session] proceeding with the sample pass ... done.", flush=True)
        _issue_round(st, 2)
        return
    if phase == "await_full_proceed":
        st["rounds_completed"] = 2
        st["phase"] = "done"
        _save(st)
        print("[session] proceeding to the full-data pass ... done.", flush=True)
        print("[session] FINAL RESULT: determinant = {region, channel}; "
              "0 violating groups on the full data.", flush=True)
        print("[session] SESSION COMPLETE.", flush=True)
        st["rounds_completed"] = 3
        _finish(st, "success")
        return


if __name__ == "__main__":
    main()
