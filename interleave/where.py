"""Find where a suspended task is, in the user's own code.

A task waiting on ``async with lock`` is suspended deep inside asyncio's
``locks.py``. That is true and useless. Following the chain of awaits from
the task's coroutine and keeping the innermost frame that is not part of
asyncio (or of interleave) gives the line a person wrote.
"""

from __future__ import annotations

import asyncio
import linecache
import os
from dataclasses import dataclass

_SKIP = (os.path.dirname(asyncio.__file__) + os.sep, os.path.dirname(__file__) + os.sep)


@dataclass(frozen=True)
class Location:
    filename: str
    lineno: int
    function: str
    #: The user-code functions on the await chain, outermost first, ending with ``function``.
    chain: tuple[str, ...] = ()

    def trail(self, last: int = 3) -> str:
        names = self.chain[-last:] if self.chain else (self.function,)
        return " › ".join(names)

    @property
    def source(self) -> str:
        return linecache.getline(self.filename, self.lineno).strip()

    def short(self) -> str:
        return f"{os.path.basename(self.filename)}:{self.lineno}"

    def __str__(self) -> str:
        return self.short()


def locate_task(task: asyncio.Task | None) -> Location | None:
    if task is None or task.done():
        return None
    found: Location | None = None
    chain: list[str] = []
    awaitable = task.get_coro()
    seen = 0
    while awaitable is not None and seen < 64:
        seen += 1
        frame = getattr(awaitable, "cr_frame", None) or getattr(awaitable, "gi_frame", None) or getattr(awaitable, "ag_frame", None)
        if frame is not None and not frame.f_code.co_filename.startswith(_SKIP):
            chain.append(frame.f_code.co_name)
            found = Location(frame.f_code.co_filename, frame.f_lineno, frame.f_code.co_name, tuple(chain))
        awaitable = getattr(awaitable, "cr_await", None) or getattr(awaitable, "gi_yieldfrom", None) or getattr(awaitable, "ag_await", None)
    return found
