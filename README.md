# interleave

**Find the task ordering that breaks your async Python code, shrink it to the one switch that matters, and replay it exactly.**

Code Olympics Winter 2026 · **Lane: Precision** · Python 3.11+ · standard library only, no dependencies

[![test](https://github.com/rdeepakpro/interleave/actions/workflows/test.yml/badge.svg)](https://github.com/rdeepakpro/interleave/actions/workflows/test.yml)

```text
$ python -m interleave examples/tickets.py
✗ test_last_seat_is_sold_once  fails under a schedule asyncio does not usually pick
    found on run 3 (auto, seed 0), shrunk to 1 forced switch in 3 replays

    AssertionError: one seat, but 2 tickets were sold
      at tickets.py:50  assert office.sold == 1, f"one seat, but {office.sold} tickets were sold"

    What happened
      t=0s      buyer#1  tickets.py:43 → tickets.py:20 buyer › buy › get  await asyncio.sleep(0.02)
      t=0.02s   buyer#1  tickets.py:20 → tickets.py:24 buyer › buy › set  await asyncio.sleep(0.02)
    ⇢ t=0.05s   buyer#2  its wait ended first; buyer#1 (in buyer › buy › set, tickets.py:24) was slower than usual  ◀ forced
      t=0.05s   buyer#2  tickets.py:43 → tickets.py:20 buyer › buy › get  await asyncio.sleep(0.02)
      t=0.05s   buyer#1  tickets.py:24 → finished
      t=0.07s   buyer#2  tickets.py:20 → tickets.py:24 buyer › buy › set  await asyncio.sleep(0.02)
      ...

    Replay it exactly  python -m interleave examples/tickets.py::test_last_seat_is_sold_once --replay 0.0.0.1
```

That test passes every time under plain `asyncio.run`. interleave found the one ordering that breaks it in three runs. It then explained the failure in a single sentence: *buyer 1's database write was slower than usual, so buyer 2 read the old seat count*. It also printed a command that reproduces the failure every time.

## Why it exists

Every team that writes async Python has a test that fails one run in a few hundred. Someone reruns CI, it goes green, and the bug ships. The failure depends on which task asyncio happened to run first, and on which network call happened to be slow. Neither of those is in the test, so it can't be reproduced, bisected or debugged.

The usual answers are to add `sleep`s and hope, or to run the test a thousand times and hope. interleave makes the ordering an **input** instead of an accident:

- **It searches** the orderings a real event loop could produce, using strategies from concurrency-testing research.
- **It shrinks** the first failure down to the fewest departures from asyncio's normal order.
- **It replays** that ordering exactly, as often as you like, including under a debugger.

A test that passes under every schedule interleave can enumerate is no longer a sample: it is a proof for that test.

Tools like this exist for other runtimes: [Loom](https://github.com/tokio-rs/loom) for Rust, [Coyote](https://github.com/microsoft/coyote) for .NET, and [FoundationDB's simulation testing](https://apple.github.io/foundationdb/testing.html). As far as I know, asyncio had nothing comparable that a person can `python -m` in ten seconds.

## Run it

No install needed. From a fresh clone, with Python 3.11 or newer (on a Mac the default `python3` may be older; use `python3.12` or similar):

```bash
python -m interleave examples/tickets.py examples/transfers.py examples/cache.py   # three hidden bugs, found (exit 1)
python -m interleave examples/tickets_fixed.py examples/transfers_fixed.py           # the fixes, proven (exit 0)
python -m unittest discover -s tests -t .                                            # interleave's own test suite
```

Or install it with `pip install -e .` to get an `interleave` command.

### In your own tests

```python
import asyncio
from interleave import check

@check(runs=500)                      # an ordinary sync function: pytest, unittest or a plain call runs it
async def test_last_seat_is_sold_once():
    office = BoxOffice(FakeDatabase(seats=1))        # build fresh state: the test runs once per schedule
    await asyncio.gather(buyer(office, 0), buyer(office, 0.05))
    assert office.sold == 1
```

When it fails, it raises `RaceFound` with the full report. Then `@check(replay="0.0.0.1")` runs that one schedule, so you can set a breakpoint and step through it.

### Options

| Option | Default | What it does |
|---|---|---|
| `--strategy` | `auto` | `auto` tries every schedule in order while that fits in half the runs (so a pass can be a proof), then samples with PCT. Or `pct`, `random`, `exhaustive`. |
| `--runs` | 1000 | Schedules per test. |
| `--seed` | 0 | The same seed always gives the same search. |
| `--timing` | `any` | `any`: a wait may end before an earlier one (a slow call). `exact`: timers fire in deadline order. |
| `--patience` | 3 | How many times the first in line may be passed over (see Fairness). |
| `--replay` | | Run one schedule from a report, instead of searching. |

Exit codes: 0 when everything passes, 1 when a failure is found, 2 for a usage error. That makes it usable in CI as-is.

## What it finds

Each example passes under plain asyncio, fails under interleave, and has a fixed version that interleave proves correct across every schedule.

| Example | Bug | How interleave shows it |
|---|---|---|
| `tickets.py` | Check-then-act across two awaits: the last seat sold twice. | 1 forced switch: one database write was slow. |
| `transfers.py` | Two locks taken in opposite orders. | `Deadlock`, naming each task and the `async with` line it is stuck on. |
| `cache.py` | Cache stampede: two misses both call the slow service. | 1 forced switch; the fix (sharing an in-flight future) passes all 28 to 56 schedules. |

It also reports:
- crashes in background tasks that nobody awaited, which asyncio would only log, later;
- livelocks, which hit the step budget;
- failures in asyncio's *normal* order, labelled as an ordinary bug rather than a race.

## How it works

`interleave/` is about 1,200 lines in five modules.

**A controlled event loop** (`loop.py`). This is a from-scratch `asyncio.AbstractEventLoop`, not a patched copy of asyncio's own. When two or more callbacks are ready, it asks a *chooser* which one runs next. Answer 0 is what asyncio itself would do, so a schedule is simply the list of answers, like `0.0.0.1`.

Asyncio's own `Task`, `Future`, `Lock`, `Queue`, `Event`, `Condition`, `TaskGroup`, `timeout` and `shield` run on it unmodified. Real I/O and threads are refused with a clear message, because they would bring back the nondeterminism the loop exists to remove; tests use async fakes instead.

**Virtual time, and timing as a choice.** `asyncio.sleep(30)` takes no real time: when nothing is ready, the clock jumps forward.

With `timing="any"` (the default), *any* pending timer may fire next, not only the earliest. A sleep in a test stands for "this call takes a while", and most real races hide in a call that is usually fast and once in a while is not. The examples above are all of that kind: under deadline order (`--timing exact`) every one of them passes. That is the evidence that this choice, not the ready-queue order, is what finds them.

**Fairness.** Unfair choosers would invent bugs: a scheduler that never runs a spinning task's partner produces a livelock no real loop would. So the oldest ready callback, and the earliest timer, can each be passed over at most `patience` times before they must run. A test checks that even a chooser that always picks the newest option cannot starve a task.

**Search** (`choosers.py`, `explore.py`). Run 1 is always asyncio's own order. After that:

- **Exhaustive:** depth-first enumeration of every schedule. After each run, the next prefix is found by bumping the last answer that still has an untried alternative. When none is left, every schedule has been run.
- **PCT** (Probabilistic Concurrency Testing, Burckhardt et al., ASPLOS 2010): give each task a random priority and always run the highest-priority ready task, then demote the running task at `depth − 1` random points. A bug that needs *d* ordering constraints is found with probability at least 1/(n·k^(d−1)) per run, for n tasks and k steps. Most real races have depth 1 or 2.
- **Random walk**, mainly as a baseline: it switches tasks so often that the failures it finds are noisy, which makes it the best test of the shrinker.

**Shrinking.** The first failing schedule is reduced in three passes, repeated until nothing changes:
1. Bisect to the shortest failing prefix.
2. Set each forced answer back to 0.
3. Lower each remaining answer toward 0.

Every candidate is actually replayed. A candidate is kept only if it fails *the same way* (same exception type, raised at the same line), so shrinking can never swap one bug for another. In the suite, a random walk's failure with several forced switches shrinks to the single switch that causes the bug.

**Locating tasks** (`where.py`). A task waiting on `async with lock` is suspended inside asyncio's `locks.py`. That's true but useless, so the locator follows the chain of awaits and keeps the innermost frame in *your* code. It also keeps the chain of function names, as in `buyer › buy › set`.

**The report** (`report.py`) groups consecutive steps of a task into one line and drops asyncio's internal callbacks. Each timer that jumps the queue becomes a sentence about which call was slow.

## Key decisions

- **Its own loop, not a patched asyncio loop.** Patching asyncio's private scheduler internals breaks between Python versions. Tasks need only a small part of the loop interface (`call_soon`, `call_at`, `time`, `create_future`, `get_debug`, `call_exception_handler`), and implementing it directly keeps the scheduler about 200 lines that a person can read. Two private hooks remain, both widely used and stable: `asyncio.events._set_running_loop`, and `Task._log_traceback` to detect never-retrieved exceptions.
- **A schedule is a list of small integers, with 0 meaning "what asyncio would do".** That gives three things for free:
  - the default run is the empty schedule;
  - "how surprising is this failure" is just the count of non-zero answers;
  - shrinking means "drive answers toward zero".
- **`timing="any"` as the default.** It is what finds real bugs. The trade-off is that a test which relies on a 1-second timeout beating a 5-second call will be told the call can be slow. That is true in production too; `--timing exact` exists for code whose correctness really does rest on deadlines.
- **`auto` as the default strategy.** Small tests get a proof rather than a sample, and large ones fall back to PCT without the user having to know which is which.
- **Standard library only.** It runs from a fresh clone with nothing to install, and its own tests use `unittest`.

## The test suite

`python -m unittest discover -s tests -t .` runs 57 tests in under a second. The ones that matter most:

- **Completeness against ground truth.** For several task shapes, the exhaustive search must observe *exactly* the set of interleavings computed independently by a reference function. Missing one would mean a false proof; a duplicate would mean wasted runs.
- **Timer orderings.** Under `timing="any"`, three sleeps must be observed in all 3! = 6 orders.
- **Same behaviour as asyncio.** With no forced switches, the loop's order matches `asyncio.run` exactly.
- **Shrinking:** the shrunk schedule still fails the same way, never has more forced switches than the original, and a noisy random-walk failure shrinks to one switch.
- **Determinism:** the same seed gives the same search, and out-of-range replay answers fall back safely.
- **Every example** passes under plain asyncio, fails under interleave, and its fix is proven across every schedule.
- **The command line:** exit codes; the printed replay command, run again, must reproduce the same failure; settings travel with the replay command; and a fresh `python -m` process runs with no colour codes when `NO_COLOR` is set.

GitHub Actions runs the suite and the examples on Python 3.11, 3.12, 3.13, 3.14 and 3.15 on every push (`.github/workflows/test.yml`); all pass.

## Limits, honestly

- **asyncio only.** Trio and AnyIO's trio backend use their own schedulers. Threads and real I/O are refused rather than controlled, so a test needs async fakes for the network, database or filesystem.
- **Each run must start from fresh state.** A test that keeps state in module globals between runs will mislead the search.
- **Schedules are tied to the code.** A schedule replays exactly against the same code and Python version. After you change the code, rerun the search rather than the old schedule. Schedule counts also differ slightly between Python versions, because asyncio's internal callbacks differ (the cache fix has 56 schedules on 3.14 and 28 on 3.15).
- **Exhaustive search grows exponentially** with the number of tasks and awaits. `auto` switches to sampling when it has to, and a PCT pass is evidence, not a proof.

## How AI was used

I built this with Claude (Claude Code, Opus 5.5) as a pair programmer during the competition window. Claude:
- proposed the project after we discarded several other ideas;
- wrote most of the code and tests to a design we agreed on;
- ran the suite, and used the failures to fix real bugs. Those included a never-retrieved task exception that asyncio only reports at garbage collection, a schedule round-trip test that was itself wrong, and examples whose "hidden" bug was not hidden at all.

Every module is meant to be explainable line by line. The design decisions above are ones I can defend, and the commit history shows the build in order.

## Layout

```text
interleave/
  loop.py       the controlled event loop: choices, virtual time, fairness, deadlock and livelock detection
  choosers.py   schedules; exhaustive, PCT and random choosers; encode/decode
  explore.py    running, searching, shrinking, replaying
  where.py      locating a suspended task in the user's own code
  report.py     the human-readable report
  __main__.py   the command line
  __init__.py   the @check decorator and public API
examples/       hidden bugs and their proven fixes
tests/          the test suite
```

MIT licence.
