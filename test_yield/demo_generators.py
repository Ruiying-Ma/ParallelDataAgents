"""Runnable demos of `yield` Use 1: generators.

Run:  python demo_generators.py

Each demo is a separate function. Read top-to-bottom; the print
statements show the *order* in which lines execute, which is the
key to understanding what `yield` does.
"""


# ──────────────────────────────────────────────────────────────────────
# Demo 1: pause/resume
#
# A function with `yield` does NOT run top-to-bottom when you call it.
# Calling it returns a generator object. Each time you ask the generator
# for the next value, it runs until the next `yield`, hands that value
# back to you, and PAUSES on that line. It resumes from the same line
# on the next request.
# ──────────────────────────────────────────────────────────────────────

def count_to(n):
    print(f"  [count_to] entered, n={n}")
    for i in range(n):
        print(f"  [count_to] about to yield {i}")
        yield i
        print(f"  [count_to] resumed after yield {i}")
    print(f"  [count_to] loop done, function returning")


def demo_1_pause_resume():
    print("\n=== Demo 1: pause/resume ===")
    print("Calling count_to(3) — does NOT print anything yet:")
    g = count_to(3)
    print(f"  got back: {g!r}\n")

    print("Now iterate with next():")
    print(f"  next() ->  {next(g)}")
    print(f"  next() ->  {next(g)}")
    print(f"  next() ->  {next(g)}")
    print("Next call would raise StopIteration:")
    try:
        next(g)
    except StopIteration:
        print("  caught StopIteration\n")

    print("Most code uses a `for` loop, which calls next() and catches")
    print("StopIteration for you:")
    for x in count_to(2):
        print(f"  for-loop got: {x}")


# ──────────────────────────────────────────────────────────────────────
# Demo 2: generator state persists between yields
#
# Local variables in the generator function survive across yields.
# This is what makes generators useful for stateful iteration.
# ──────────────────────────────────────────────────────────────────────

def running_sum(values):
    total = 0
    for v in values:
        total += v
        yield total          # pause; `total` is preserved for next resume


def demo_2_state_persists():
    print("\n\n=== Demo 2: state persists between yields ===")
    print("running_sum([10, 20, 30, 40]):")
    for s in running_sum([10, 20, 30, 40]):
        print(f"  {s}")
    print("Each yielded value uses `total` from the PREVIOUS iteration —")
    print("the variable wasn't reset because the function never restarted.")


# ──────────────────────────────────────────────────────────────────────
# Demo 3: lazy evaluation
#
# A generator only does work when asked. If you stop iterating early,
# the rest is never computed. Compare to building a list, which always
# computes everything up front.
# ──────────────────────────────────────────────────────────────────────

def expensive_squares(n):
    for i in range(n):
        print(f"  [expensive_squares] computing {i}*{i}")
        yield i * i


def demo_3_lazy():
    print("\n\n=== Demo 3: lazy evaluation ===")
    print("Build a list of squares for n=5 — all 5 are computed up front:")
    squares_list = [i * i for i in range(5)]
    print(f"  list: {squares_list}")

    print("\nNow use a generator — nothing happens until we iterate:")
    g = expensive_squares(5)
    print(f"  generator created: {g!r}  (no work done yet)")

    print("\nGrab the first 3 values and stop:")
    grabbed = []
    for x in g:
        grabbed.append(x)
        if len(grabbed) == 3:
            break
    print(f"  grabbed: {grabbed}")
    print("Notice values 9 and 16 were NEVER computed — we stopped early.")


# ──────────────────────────────────────────────────────────────────────
# Demo 4: infinite generator
#
# Because generators are lazy, a generator can represent an
# *infinite* sequence safely. You couldn't do this with a list.
# ──────────────────────────────────────────────────────────────────────

def naturals():
    n = 0
    while True:           # never ends — but we only run as far as the caller asks
        yield n
        n += 1


def demo_4_infinite():
    print("\n\n=== Demo 4: infinite generator ===")
    print("naturals() is an infinite sequence. We pull just the first 5:")
    g = naturals()
    for _ in range(5):
        print(f"  {next(g)}")
    print("Generator is still alive; you could keep pulling forever.")


# ──────────────────────────────────────────────────────────────────────
# Demo 5: multiple independent generators
#
# Each call to a generator function creates a *fresh* generator with
# its own state. They don't share variables.
# ──────────────────────────────────────────────────────────────────────

def demo_5_independent():
    print("\n\n=== Demo 5: independent generator instances ===")
    a = count_to(3)
    b = count_to(3)
    print("Interleave next() calls on two separate generators:")
    print(f"  a -> {next(a)}")
    print(f"  b -> {next(b)}")
    print(f"  a -> {next(a)}")
    print(f"  a -> {next(a)}     # `a` is now exhausted; `b` still at 1")
    print(f"  b -> {next(b)}")
    print(f"  b -> {next(b)}")


if __name__ == "__main__":
    demo_1_pause_resume()
    demo_2_state_persists()
    demo_3_lazy()
    demo_4_infinite()
    demo_5_independent()
    print("\n\nDone. Re-read the printed output and match each line back to")
    print("the source — that's the fastest way to internalize `yield`.")
