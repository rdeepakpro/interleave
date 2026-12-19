"""interleave: find the task ordering that breaks your async Python code, and replay it exactly.

    from interleave import check

    @check(runs=500)
    async def test_last_seat_is_sold_once():
        office = BoxOffice(FakeDatabase(seats=1))
        await asyncio.gather(buyer(office, 0), buyer(office, 0.05))
        assert office.sold == 1

The decorated test is an ordinary synchronous function, so pytest, unittest
or a plain call can run it. It raises ``RaceFound`` with the shortest failing
schedule it could find, explained step by step.
"""

from __future__ import annotations

import sys

if sys.version_info < (3, 11):  # noqa: UP036 - the check is the point
    raise ImportError(
        f"interleave needs Python 3.11 or newer; this is {sys.version.split()[0]}. "
        "Run it with a newer interpreter, for example python3.12 -m interleave ..."
    )

import functools
from typing import Any, Callable

from .choosers import decode, encode
from .explore import STRATEGIES, Failure, Outcome, Result, Settings, explore, replay
from .loop import ControlledLoop, Deadlock, StepLimit, UnsupportedIO
from .report import describe, timeline

__all__ = [
    "check", "explore", "replay", "RaceFound", "Result", "Failure", "Outcome", "Settings",
    "ControlledLoop", "Deadlock", "StepLimit", "UnsupportedIO", "STRATEGIES", "encode", "decode", "describe",
]
__version__ = "0.1.0"


class RaceFound(AssertionError):
    """A schedule was found under which the test fails. The message is the full report."""

    def __init__(self, result: Result):
        self.result = result
        hint = f'@check(replay="{result.failure.replay}") reruns exactly this schedule' if result.failure else None
        super().__init__("\n" + describe(result, hint))


def check(fn: Callable[..., Any] | None = None, *, replay: str | None = None, **options: Any) -> Any:
    """Decorate an async test so that it is explored under many schedules when called.

    Options are those of ``explore``: runs, strategy, seed, depth, timing,
    patience, max_steps. ``replay="0.1.0.2"`` runs that one schedule instead
    and raises with its trace if it fails, for stepping through in a debugger.
    """

    def wrap(test: Callable[..., Any]) -> Callable[..., None]:
        @functools.wraps(test)
        def runner(*args: Any, **kwargs: Any) -> None:
            def fresh() -> Any:
                return test(*args, **kwargs)

            name = getattr(test, "__qualname__", "test")
            if replay is not None:
                settings = Settings(options.get("max_steps", 20_000), options.get("timing", "any"), options.get("patience", 3))
                outcome = globals()["replay"](fresh, decode(replay), settings)
                if outcome.failed:
                    result = Result(name, "replay", 0, 1, 1, 0.0, Failure(outcome, outcome, 1, 0), settings=settings)
                    raise RaceFound(result) from outcome.error
                return
            result = explore(fresh, name=name, **options)
            if not result.ok:
                raise RaceFound(result) from result.failure.shrunk.error if result.failure else None

        runner.__interleave_test__ = test  # type: ignore[attr-defined]
        runner.__interleave_options__ = options  # type: ignore[attr-defined]
        return runner

    return wrap(fn) if fn is not None else wrap
