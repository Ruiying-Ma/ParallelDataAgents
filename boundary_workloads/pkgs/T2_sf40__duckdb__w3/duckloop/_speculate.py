"""Speculative execution through the [Y/N] prompts of one call (a "chain").

A ``con.loop`` / ``con.execute`` call is a fixed sequence of STEPS separated by
PROMPTS. ``run_chain`` runs the steps up to the first prompt in the caller's
thread, as before. From then on a background worker runs EVERY remaining step,
in order, as if each later prompt were answered yes: at a prompt it records the
prompt and carries straight on. The caller's thread only asks and shows:

* each step's output goes to the SEGMENT it belongs to (segment k = the output
  between prompt k and the next prompt / the end). A segment is buffered until
  the agent answers yes at the prompt before it, then shown (and, if the worker
  is still in it, continued live);
* Y at prompt k        -> show segment k; then prompt k+1 (already computed) or
                          the call's result / error;
* N / EOF at prompt k  -> stop the worker, wait until it has stopped, discard
                          every segment after k, run prompt k's ``on_no``;
* no answer at prompt k within ``SPECULATION_BUDGET_S`` (from when it was shown)
                       -> stop the whole chain (the prompt keeps waiting). Finished
                          steps are kept; the stopped step keeps what it finished
                          in its own state (pooled queries, a materialized prefix,
                          finished replica queries) and its output after its last
                          mark is dropped;
* Y after such a stop  -> the chain resumes from the stopped step (and keeps
                          chaining), with a fresh clock at the next prompt.

Steps run strictly one after another, so the stage the agent is waiting on never
competes with a later one. A step is ``step(ctl) -> NEXT | Prompt | Done``.
``ctl`` is ``None`` for a step run live before the first prompt. Step code
registers how to interrupt what it runs (``interruptible``), raises ``Stopped``
when it notices ``ctl.stopped``, and calls ``mark(ctl)`` after printing output
that stays valid if it is stopped later (a mark is also set when a step starts).
The agent is not told about any of this; the prompt text is unchanged.

A progress bar is written with ``write_frame`` (one redraw) and ``end_frames``
(its final frame + newline). When a buffered segment is shown, a FINISHED bar is
dropped entirely (the run is over; its elapsed time is reported anyway) and an
unfinished one is collapsed to its latest frame, which the live redraws continue.
"""
from __future__ import annotations

import contextlib
import sys
import threading
import time

# How long the chain may run while the agent has not answered the prompt shown.
SPECULATION_BUDGET_S = 60.0


class Stopped(Exception):
    """The speculative chain was stopped (answer N, or the budget expired)."""


NEXT = None   # a step's "go on to the next step" result


class Prompt:
    """A [Y/N] prompt reached after a step. ``on_no()`` runs in the caller's
    thread on a no: it prints the usual message and returns the call's value."""

    def __init__(self, question, on_no, label=""):
        self.question, self.on_no, self.label = question, on_no, label


class Done:
    """The call ends here and returns ``value``."""

    def __init__(self, value):
        self.value = value


class Control:
    """Handed to the steps a speculative worker runs (see the module docstring)."""

    def __init__(self, router):
        self._router = router
        self._stopped = threading.Event()
        self._lock = threading.Lock()
        self._hooks = {}
        self._next = 0

    @property
    def stopped(self):
        return self._stopped.is_set()

    def stop(self):
        """Set the stop flag and run every registered interrupt hook (once)."""
        with self._lock:
            if self._stopped.is_set():
                return
            self._stopped.set()
            hooks = list(self._hooks.values())
            self._hooks.clear()
        for fn in hooks:
            with contextlib.suppress(Exception):
                fn()

    def _on_stop(self, fn):
        with self._lock:
            if not self._stopped.is_set():
                self._next += 1
                self._hooks[self._next] = fn
                return self._next
        with contextlib.suppress(Exception):   # already stopped: interrupt now
            fn()
        return None

    def _off(self, token):
        if token is not None:
            with self._lock:
                self._hooks.pop(token, None)


def stopped(ctl):
    return ctl is not None and ctl.stopped


def check(ctl):
    """Raise ``Stopped`` if the chain was stopped."""
    if stopped(ctl):
        raise Stopped()


def mark(ctl):
    """Everything this step printed so far stays valid even if it is stopped."""
    if ctl is not None and ctl._router is not None:
        ctl._router.mark()


@contextlib.contextmanager
def interruptible(ctl, fn):
    """While the block runs, a stop calls ``fn`` (e.g. a cursor's interrupt)."""
    if ctl is None:
        yield
        return
    token = ctl._on_stop(fn)
    try:
        yield
    finally:
        ctl._off(token)


# ── output routing ───────────────────────────────────────────────────────────
class _Router:
    """Output written by any thread other than the caller's (the worker and its
    pool threads) goes to the worker's current segment: straight through if the
    caller is showing that segment, else into its buffer. The caller's own output
    (prompts, ``on_no``) passes straight through."""

    def __init__(self):
        self.lock = threading.RLock()
        self.main = threading.get_ident()
        self.wseg = 1            # the segment the worker is writing
        self.live = None         # the segment the caller is showing (None: asking)
        self.bufs = {}           # segment -> [(real stream, text, kind)]
        self.marks = {}          # segment -> buffer length at the last mark
        self.real_out, self.real_err = sys.stdout, sys.stderr
        sys.stdout = _Stream(self, self.real_out)
        sys.stderr = _Stream(self, self.real_err)

    def route(self, real, text, kind):
        """Under ``lock``: True if the text was buffered (else write it through)."""
        if threading.get_ident() == self.main or self.live == self.wseg:
            return False
        self.bufs.setdefault(self.wseg, []).append((real, text, kind))
        return True

    def mark(self):
        with self.lock:
            self.marks[self.wseg] = len(self.bufs.get(self.wseg, ()))

    def truncate(self):
        """Drop the worker's segment output after its last mark (a stop)."""
        with self.lock:
            buf = self.bufs.get(self.wseg)
            if buf is not None:
                del buf[self.marks.get(self.wseg, 0):]

    def next_segment(self):
        with self.lock:
            self.wseg += 1

    def show(self, seg):
        """Write segment ``seg``'s buffer out (finished bars dropped, an
        unfinished bar collapsed to its latest frame), then show it live."""
        with self.lock:
            frame = None                      # latest frame of an unfinished bar
            for real, text, kind in self.bufs.pop(seg, []):
                if kind == "frame":
                    frame = (real, text)
                    continue
                frame = None                  # "end" (bar finished) or other output
                if kind == "text":
                    real.write(text)
            if frame is not None:
                frame[0].write(frame[1])
            self.marks.pop(seg, None)
            self.live = seg
            for real in (self.real_out, self.real_err):
                with contextlib.suppress(Exception):
                    real.flush()

    def hide(self):
        with self.lock:
            self.live = None

    def uninstall(self):
        with self.lock:
            self.live = None
            self.bufs.clear()
            if isinstance(sys.stdout, _Stream) and sys.stdout._router is self:
                sys.stdout = self.real_out
            if isinstance(sys.stderr, _Stream) and sys.stderr._router is self:
                sys.stderr = self.real_err


class _Stream:
    def __init__(self, router, real):
        self._router = router
        self._real = real

    def write(self, text, kind="text"):
        r = self._router
        with r.lock:
            if r.route(self._real, text, kind):
                return len(text)
            n = self._real.write(text)
        if kind != "text":
            self._real.flush()
        return n

    def flush(self):
        r = self._router
        with r.lock:
            if threading.get_ident() != r.main and r.live != r.wseg:
                return None
        return self._real.flush()

    def __getattr__(self, name):
        return getattr(self._real, name)


def write_frame(text):
    """Write one progress-bar redraw (see the module docstring)."""
    _write_tagged(text, "frame")


def end_frames(text):
    """Write a progress bar's final frame (incl. its newline): the bar is finished."""
    _write_tagged(text, "end")


def _write_tagged(text, kind):
    out = sys.stdout
    if isinstance(out, _Stream):
        out.write(text, kind)
    else:
        out.write(text)
        out.flush()


# ── the chain ────────────────────────────────────────────────────────────────
def run_chain(ask, steps, *, logger=None, label="", budget_s=None):
    """Run ``steps`` (see the module docstring); returns the call's value."""
    pos = 0
    while pos < len(steps):                       # live, up to the first prompt
        act = steps[pos](None)
        pos += 1
        if isinstance(act, Done):
            return act.value
        if isinstance(act, Prompt):
            return _Chain(steps, pos, logger, label,
                          SPECULATION_BUDGET_S if budget_s is None else budget_s
                          ).run(ask, act)
    return None


class _Chain:
    def __init__(self, steps, pos, logger, label, budget):
        self.steps, self.pos = steps, pos
        self.logger, self.label, self.budget = logger, label, budget
        self.cond = threading.Condition()
        self.events = {}        # segment -> ("prompt", Prompt) | ("done", v) | ("error", e)
        self.worker = None
        self.ctl = None
        self.router = None

    def _ev(self, event, **kw):
        if self.logger is not None:
            with contextlib.suppress(Exception):
                self.logger.event(event, chain=self.label, **kw)

    # -- worker --
    def _start(self, resume=False):
        self.ctl = Control(self.router)
        self.worker = threading.Thread(target=self._work, args=(self.ctl,),
                                       name=f"speculate-{self.label}", daemon=True)
        self._ev("spec_resume" if resume else "spec_start", step=self.pos)
        self.worker.start()

    def _work(self, ctl):
        state = "stopped"
        while True:
            with self.cond:
                pos = self.pos
            if pos >= len(self.steps):
                state = "done"
                break
            self.router.mark()                    # a step's output starts valid
            try:
                act = self.steps[pos](ctl)
            except Stopped:
                self.router.truncate()
                break
            except BaseException as e:            # noqa: BLE001 -- raised on a yes
                if ctl.stopped:
                    self.router.truncate()
                    break
                self._record(("error", e))
                state = "error"
                break
            with self.cond:
                self.pos += 1
            if isinstance(act, Prompt):
                self._record(("prompt", act))
                self.router.next_segment()
            elif isinstance(act, Done):
                self._record(("done", act.value))
                state = "done"
                break
            if ctl.stopped:
                break
        self._ev("spec_end", state=state, step=self.pos)

    def _record(self, ev):
        with self.cond:
            self.events[self.router.wseg] = ev
            self.cond.notify_all()

    def _stop(self):
        if self.ctl is not None:
            self.ctl.stop()
        if self.worker is not None:
            self.worker.join()

    # -- caller --
    def run(self, ask, prompt):
        self.router = _Router()
        seg = 0                                   # prompt `seg + 1` precedes segment seg + 1
        self._start()
        try:
            while True:
                answered = {"v": False}
                lock = threading.Lock()

                def _expire():
                    with lock:
                        if answered["v"]:
                            return
                    if self.worker.is_alive():
                        self._ev("spec_expire", budget_s=self.budget, prompt=prompt.label)
                        self.ctl.stop()

                timer = threading.Timer(self.budget, _expire)
                timer.daemon = True
                t_ask = time.perf_counter()
                timer.start()
                try:
                    proceed = ask(prompt.question)
                finally:
                    with lock:
                        answered["v"] = True
                    timer.cancel()
                with self.cond:
                    ahead = max(self.events, default=0)
                    finished = any(k != "prompt" for k, _ in self.events.values())
                self._ev("answer", prompt=prompt.label, proceed=bool(proceed),
                         waited_s=time.perf_counter() - t_ask,
                         worker=("running" if self.worker.is_alive()
                                 else "finished" if finished else "stopped"),
                         segments_ready=ahead - seg)
                if not proceed:
                    self._stop()
                    self.router.uninstall()
                    return prompt.on_no()
                seg += 1
                if not self.worker.is_alive():
                    self.worker.join()
                    with self.cond:
                        finished = any(k != "prompt" for k, _ in self.events.values())
                    if not finished:              # stopped by the budget -> resume
                        self._start(resume=True)
                self.router.show(seg)
                with self.cond:
                    while seg not in self.events:
                        self.cond.wait()
                self.router.hide()
                kind, val = self.events[seg]
                if kind == "prompt":
                    prompt = val
                    continue
                self.worker.join()
                self.router.uninstall()
                if kind == "error":
                    raise val
                return val
        finally:
            self._stop()
            self.router.uninstall()
