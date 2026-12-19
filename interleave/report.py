"""Turn a result into something a person reads once and understands."""

from __future__ import annotations

import os
import sys
from typing import TextIO

from .explore import Outcome, Result, raise_site
from .loop import Deadlock, Step, StepLimit
from .where import Location


class Style:
    def __init__(self, enabled: bool):
        self.enabled = enabled

    def _w(self, code: str, text: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.enabled else text

    def bold(self, t: str) -> str:
        return self._w("1", t)

    def dim(self, t: str) -> str:
        return self._w("2", t)

    def red(self, t: str) -> str:
        return self._w("31", t)

    def green(self, t: str) -> str:
        return self._w("32", t)

    def yellow(self, t: str) -> str:
        return self._w("33", t)


def use_colour(stream: TextIO) -> bool:
    return hasattr(stream, "isatty") and stream.isatty() and not os.environ.get("NO_COLOR")


def describe(result: Result, replay_hint: str | None = None, style: Style | None = None) -> str:
    st = style or Style(False)
    lines: list[str] = []
    runs = f"{result.runs} schedule{'s' if result.runs != 1 else ''}"
    if result.ok:
        if result.exhausted:
            lines.append(f"{st.green('✓')} {st.bold(result.name)}  passes in every possible schedule ({runs}, checked exhaustively)")
        else:
            lines.append(f"{st.green('✓')} {st.bold(result.name)}  no failure in {runs} ({result.distinct} distinct, {result.strategy}, seed {result.seed})")
        for note in result.notes:
            lines.append(st.dim(f"    {note}"))
        return "\n".join(lines)

    f = result.failure
    assert f is not None
    out = f.shrunk
    kind = "deadlock" if isinstance(out.error, Deadlock) else "livelock" if isinstance(out.error, StepLimit) else "fails"
    switches = f"{out.forced} forced switch{'es' if out.forced != 1 else ''}"
    if result.strategy == "replay":
        lines.append(f"{st.red('✗')} {st.bold(result.name)}  {kind} under schedule {f.replay} ({switches})")
    elif out.forced == 0:
        lines.append(f"{st.red('✗')} {st.bold(result.name)}  {kind} in asyncio's normal order")
    else:
        lines.append(f"{st.red('✗')} {st.bold(result.name)}  {kind} under a schedule asyncio does not usually pick")
    for note in result.notes:
        lines.append(st.yellow(f"    {note}"))
    if result.strategy != "replay":
        lines.append(st.dim(f"    found on run {f.found_on_run} ({result.strategy}, seed {result.seed}), shrunk to {switches} in {f.shrink_runs} replays"))
    lines.append("")
    lines.extend("    " + l for l in _error_lines(out, st))
    lines.append("")
    lines.append(f"    {st.bold('What happened')}")
    lines.extend("    " + l for l in timeline(out.trace, st))
    lines.append("")
    if replay_hint:
        lines.append(f"    {st.bold('Replay it exactly')}  {replay_hint}")
    lines.append(st.dim(f"    schedule {f.replay}"))
    return "\n".join(lines)


def _error_lines(out: Outcome, st: Style) -> list[str]:
    err = out.error
    if isinstance(err, Deadlock):
        rows = [st.red("Deadlock: every task is waiting for another.")]
        for name, loc in err.waiting:
            if name == "test" and len(err.waiting) > 1:
                continue  # the test itself is only waiting for its tasks; the cycle is among them
            rows.append(f"  {name} waits at {loc} {loc.trail()}  {st.dim(loc.source)}" if loc else f"  {name}")
        return rows
    if isinstance(err, StepLimit):
        return [st.red(str(err))]
    message = f"{type(err).__name__}: {err}" if str(err) else type(err).__name__
    rows = [st.red(message)]
    site = raise_site(err) if err else None
    if site:
        rows.append(f"  at {site}  {st.dim(site.source)}")
    return rows


def timeline(trace: list[Step], st: Style) -> list[str]:
    """The run as a story: one line per stretch of a task running, timers called out, forced switches marked.

    Steps that are asyncio bookkeeping (gather's callbacks and the like) are
    left out unless the schedule turned on them.
    """
    rows: list[str] = []
    width = max((len(s.owner) for s in trace if not s.owner.startswith("<")), default=8)
    last_owner = None
    for step in trace:
        internal = step.owner.startswith("<")
        forced = step.choice != 0
        if internal and not forced:
            continue
        clock = f"t={step.time:.3g}s".ljust(9)
        if step.timer:
            # A timer firing is the end of a wait: say whose, and whether it jumped the queue.
            if forced and step.overtook:
                slow = ", ".join(_who(o) for o in step.overtook)
                rows.append(f"{st.yellow('⇢')} {clock} {step.owner:<{width}}  its wait ended first; {slow} was slower than usual  {st.yellow('◀ forced')}")
            last_owner = None
            continue
        if step.owner == last_owner and not forced:
            # Merge into the previous line: same task carrying on.
            rows[-1] = _row(step, clock, width, st, rows[-1])
            continue
        marker = st.yellow("  ◀ forced") if forced else ""
        if forced and step.overtook:
            marker = st.yellow(f"  ◀ forced, ahead of {', '.join(n for n, _ in step.overtook)}")
        rows.append(_row(step, clock, width, st) + marker)
        last_owner = step.owner
    return rows


def _row(step: Step, clock: str, width: int, st: Style, merge_into: str | None = None) -> str:
    end = step.after
    where = f"{end} {end.trail()}  {st.dim(end.source)}" if end else st.dim("finished")
    if merge_into is not None:
        head = merge_into.split(" → ")[0]
        return f"{head} → {where}"
    start = step.before.short() if step.before else "start"
    return f"  {clock} {step.owner:<{width}}  {start} → {where}"


def _who(entry: tuple[str, Location | None]) -> str:
    name, loc = entry
    return f"{name} (in {loc.trail()}, {loc})" if loc else name


def print_result(result: Result, replay_hint: str | None = None, stream: TextIO = sys.stdout) -> None:
    print(describe(result, replay_hint, Style(use_colour(stream))), file=stream)
