"""Run a test under many schedules, and turn the first failure into a minimal, replayable one."""

from __future__ import annotations

import asyncio
import os
import random
import time
import traceback
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from .choosers import PCT, Exhaustive, RandomWalk, Recording, Scripted, encode
from .loop import ControlledLoop, Deadlock, Step, StepLimit
from .where import Location

TestFn = Callable[[], Awaitable[Any]]

STRATEGIES = ("auto", "pct", "random", "exhaustive")
_PACKAGE = os.path.dirname(__file__) + os.sep
_ASYNCIO = os.path.dirname(asyncio.__file__) + os.sep


@dataclass(frozen=True)
class Settings:
    """How a run is set up; replays must use the same settings as the run they replay."""

    max_steps: int = 20_000
    timing: str = "any"
    patience: int = 3


@dataclass
class Outcome:
    """One run of a test under one schedule."""

    schedule: list[int]
    widths: list[int]
    trace: list[Step]
    error: BaseException | None

    @property
    def failed(self) -> bool:
        return self.error is not None

    @property
    def forced(self) -> int:
        """How many times this run departed from asyncio's own order."""
        return sum(1 for c in self.schedule if c != 0)

    def signature(self) -> tuple:
        """What makes two failures 'the same bug': the exception type and where it was raised."""
        if self.error is None:
            return ()
        if isinstance(self.error, Deadlock):
            return ("Deadlock", tuple(sorted(str(loc) for _, loc in self.error.waiting if loc)))
        return (type(self.error).__name__, str(raise_site(self.error)))


@dataclass
class Failure:
    found: Outcome
    shrunk: Outcome
    found_on_run: int
    shrink_runs: int

    @property
    def replay(self) -> str:
        return encode(self.shrunk.schedule)


@dataclass
class Result:
    name: str
    strategy: str
    seed: int
    runs: int
    distinct: int
    elapsed: float
    failure: Failure | None = None
    #: True when the exhaustive strategy ran every schedule there is.
    exhausted: bool = False
    longest: int = 0
    notes: list[str] = field(default_factory=list)
    settings: Settings = field(default_factory=Settings)

    @property
    def ok(self) -> bool:
        return self.failure is None


class NotAsync(TypeError):
    """The test is not an async function: a usage error, raised to the caller, never reported as a race."""


def run_once(test: TestFn, chooser: Recording, settings: Settings = Settings()) -> Outcome:
    """Run the test once on a fresh controlled loop and record what happened."""
    loop = ControlledLoop(chooser, settings.max_steps, settings.timing, settings.patience)
    error: BaseException | None = None
    try:
        coro = test()
        if not asyncio.iscoroutine(coro):
            raise NotAsync(f"{getattr(test, '__name__', test)!r} must be an async function (async def); it returned {type(coro).__name__}")
        loop.run_until_complete(loop.create_task(coro, name="test"))
    except (KeyboardInterrupt, SystemExit, NotAsync):
        raise
    except BaseException as exc:  # noqa: BLE001 - every way a test can fail is a result here
        error = exc
    if error is None and loop.unhandled:
        # A background task crashed and nobody awaited it: asyncio would only log this.
        error = loop.unhandled[0]
    _wind_down(loop)
    return Outcome(list(chooser.choices), list(chooser.widths), loop.trace, error)


def _wind_down(loop: ControlledLoop) -> None:
    """Cancel whatever a failed run left behind, so it cannot leak into the next run or warn at exit."""
    pending = loop.pending_tasks()
    for task in pending:
        task.cancel()
    if pending:
        try:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        except BaseException:  # noqa: BLE001 - best effort; the run's own result is already recorded
            pass
    loop.close()


def replay(test: TestFn, schedule: list[int], settings: Settings = Settings()) -> Outcome:
    return run_once(test, Scripted(schedule), settings)


def explore(
    test: TestFn,
    *,
    runs: int = 1000,
    strategy: str = "auto",
    seed: int = 0,
    depth: int = 2,
    max_steps: int = 20_000,
    timing: str = "any",
    patience: int = 3,
    shrink: bool = True,
    name: str | None = None,
) -> Result:
    """Look for a schedule under which ``test`` fails.

    ``test`` is an async function with no arguments that builds its own state,
    starts its tasks and asserts what must hold. It is called once per run.
    """
    if strategy not in STRATEGIES:
        raise ValueError(f"strategy must be one of {', '.join(STRATEGIES)}, not {strategy!r}")
    if runs < 1:
        raise ValueError("runs must be at least 1")
    if timing not in ("any", "exact"):
        raise ValueError(f'timing must be "any" or "exact", not {timing!r}')
    settings = Settings(max_steps, timing, patience)
    name = name or getattr(test, "__qualname__", None) or "test"
    rng = random.Random(seed)
    started = time.perf_counter()
    seen: set[tuple[int, ...]] = set()
    result = Result(name, strategy, seed, 0, 0, 0.0, settings=settings)

    def finish(failure: Outcome | None, on_run: int) -> Result:
        if failure is not None:
            shrunk, cost = shrink_failure(test, failure, settings) if shrink else (failure, 0)
            result.failure = Failure(failure, shrunk, on_run, cost)
        result.distinct = len(seen)
        result.elapsed = time.perf_counter() - started
        return result

    # Run 1 is always asyncio's own order: if the test fails even there, it is not a race.
    first = run_once(test, Scripted([]), settings)
    result.runs = 1
    result.longest = len(first.schedule)
    seen.add(tuple(first.schedule))
    if first.failed:
        result.notes.append("fails in asyncio's normal order: this is an ordinary bug, not a race")
        return finish(first, 1)
    if not first.schedule:
        result.notes.append("the test never had two things ready at once, so there is only one schedule")
        result.exhausted = True
        return finish(None, 1)

    # Phase 1, enumeration: walk every schedule in turn. If the walk completes, a pass is a proof.
    # "auto" spends up to half its runs here, then samples with PCT; "exhaustive" never samples.
    prefix: list[int] | None = Exhaustive.next_prefix(first.schedule, first.widths)
    enumerate_until = {"exhaustive": runs, "auto": max(2, runs // 2)}.get(strategy, 0)
    sampling = strategy in ("pct", "random")
    while result.runs < runs:
        if not sampling:
            if prefix is None:
                result.exhausted = True
                break
            if result.runs >= enumerate_until:
                # Phase 2, sampling: too many schedules to try them all.
                sampling = True
                result.strategy = "auto: pct"
                result.notes.append(f"too many schedules to try them all; tried {result.runs} in order, then sampled with PCT")
        if not sampling:
            chooser: Recording = Exhaustive(prefix)  # type: ignore[arg-type]
        elif strategy == "random":
            chooser = RandomWalk(rng)
        else:
            chooser = PCT(rng, depth, result.longest)
        outcome = run_once(test, chooser, settings)
        result.runs += 1
        result.longest = max(result.longest, len(outcome.schedule))
        seen.add(tuple(outcome.schedule))
        if outcome.failed:
            return finish(outcome, result.runs)
        if not sampling:
            prefix = Exhaustive.next_prefix(outcome.schedule, outcome.widths)
    if not sampling and prefix is None:
        result.exhausted = True
    return finish(None, result.runs)


def shrink_failure(test: TestFn, failure: Outcome, settings: Settings = Settings(), budget: int = 400) -> tuple[Outcome, int]:
    """Make a failing schedule as close to asyncio's own order as it can be while failing the same way.

    Three passes, repeated until nothing changes: cut the schedule to the
    shortest prefix that still fails (the rest runs in asyncio's order), set
    each forced answer back to 0, and lower each remaining answer toward 0.
    Each candidate is checked by actually running it, so the result is a real
    failing run, not an approximation of one.
    """
    target = failure.signature()
    best = failure
    cost = 0

    def attempt(schedule: list[int]) -> Outcome | None:
        nonlocal cost
        if cost >= budget:
            return None
        cost += 1
        out = replay(test, schedule, settings)
        return out if out.failed and out.signature() == target else None

    changed = True
    while changed and cost < budget:
        changed = False
        sched = _trim(best.schedule)

        # 1. Shortest failing prefix, by bisection on the length.
        lo, hi = 0, len(sched)
        while lo < hi and cost < budget:
            mid = (lo + hi) // 2
            out = attempt(sched[:mid])
            if out is not None:
                hi = mid
                if _better(out, best):
                    best = out
            else:
                lo = mid + 1
        sched = _trim(best.schedule)

        # 2. Undo forced switches one at a time, latest first.
        for i in range(len(sched) - 1, -1, -1):
            if sched[i] == 0:
                continue
            candidate = sched[:i] + [0] + sched[i + 1 :]
            out = attempt(candidate)
            if out is not None and _better(out, best):
                best, sched, changed = out, _trim(out.schedule), True
                sched = sched + [0] * (len(candidate) - len(sched))

        # 3. Prefer the nearest alternative: lower answers make the trace easier to read.
        sched = _trim(best.schedule)
        for i, c in enumerate(sched):
            for smaller in range(1, c):
                out = attempt(sched[:i] + [smaller] + sched[i + 1 :])
                if out is not None and _better(out, best):
                    best, changed = out, True
                    break
            sched = _trim(best.schedule)
            if i >= len(sched):
                break
    return best, cost


def _trim(schedule: list[int]) -> list[int]:
    s = list(schedule)
    while s and s[-1] == 0:
        s.pop()
    return s


def _better(a: Outcome, b: Outcome) -> bool:
    """Fewer forced switches first, then a shorter schedule, then smaller answers."""
    ka = (a.forced, len(_trim(a.schedule)), sum(a.schedule))
    kb = (b.forced, len(_trim(b.schedule)), sum(b.schedule))
    return ka < kb


def raise_site(error: BaseException) -> Location | None:
    """The innermost frame of the user's own code in an exception's traceback."""
    site: Location | None = None
    for frame, lineno in traceback.walk_tb(error.__traceback__):
        filename = frame.f_code.co_filename
        if filename.startswith((_PACKAGE, _ASYNCIO)):
            continue
        site = Location(filename, lineno, frame.f_code.co_name)
    return site
