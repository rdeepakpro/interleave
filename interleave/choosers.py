"""Ways of choosing what runs next.

A *schedule* is the list of answers given at each contested step (a step
where two or more callbacks were ready). Answer 0 is what asyncio itself
would do: run the oldest ready callback. So the all-zero schedule is the
ordinary asyncio run, and every non-zero answer is a forced switch away from
it. Shrinking a failure means driving answers back to zero.
"""

from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING, Hashable

from .loop import owner_of

if TYPE_CHECKING:
    from .loop import ControlledLoop


class Recording:
    """Base chooser: records every answer and how many options there were."""

    def __init__(self) -> None:
        self.choices: list[int] = []
        self.widths: list[int] = []

    def choose(self, ready: list[asyncio.Handle], loop: ControlledLoop) -> int:
        i = len(self.choices)
        c = self.pick(ready, i)
        c = c if 0 <= c < len(ready) else 0
        self.choices.append(c)
        self.widths.append(len(ready))
        return c

    def pick(self, ready: list[asyncio.Handle], i: int) -> int:
        return 0


class Scripted(Recording):
    """Replays a schedule; past its end, asyncio's own order."""

    def __init__(self, schedule: list[int]):
        super().__init__()
        self.schedule = schedule

    def pick(self, ready: list[asyncio.Handle], i: int) -> int:
        return self.schedule[i] if i < len(self.schedule) else 0


class RandomWalk(Recording):
    """A uniformly random ready callback at every contested step."""

    def __init__(self, rng: random.Random):
        super().__init__()
        self.rng = rng

    def pick(self, ready: list[asyncio.Handle], i: int) -> int:
        return self.rng.randrange(len(ready))


class PCT(Recording):
    """Probabilistic Concurrency Testing (Burckhardt et al., ASPLOS 2010).

    Each task gets a random priority and the highest-priority ready task
    always runs. At ``depth - 1`` randomly chosen steps the running task's
    priority drops below everyone else's. Most real concurrency bugs need
    only one or two such ordering constraints (their *depth*), and for a bug
    of depth d among n tasks and k steps PCT finds it with probability at
    least 1 / (n * k^(d-1)) per run: far better than a random walk, which
    tends to interleave so finely that it rarely lets one task run a whole
    critical section while another is paused in the middle of its own.
    """

    def __init__(self, rng: random.Random, depth: int, expected_steps: int):
        super().__init__()
        self.rng = rng
        self.depth = max(1, depth)
        self.priority: dict[Hashable, float] = {}
        steps = max(1, expected_steps)
        self.change_points = set(rng.sample(range(steps), min(self.depth - 1, steps)))
        self.lowered = 0

    def _key(self, handle: asyncio.Handle) -> Hashable:
        task = owner_of(handle)
        if task is not None:
            return task
        # Callbacks that belong to no task (future done-callbacks, call_soon from user code)
        # are grouped by the function they run.
        return getattr(handle, "_callback", None)

    def _priority(self, key: Hashable) -> float:
        if key not in self.priority:
            # New tasks get a random high priority; lowered ones sit below every fresh one.
            self.priority[key] = self.depth + self.rng.random()
        return self.priority[key]

    def pick(self, ready: list[asyncio.Handle], i: int) -> int:
        best = max(range(len(ready)), key=lambda j: self._priority(self._key(ready[j])))
        if i in self.change_points:
            self.lowered += 1
            self.priority[self._key(ready[best])] = self.depth - self.lowered - self.rng.random() * 0.5
            best = max(range(len(ready)), key=lambda j: self._priority(self._key(ready[j])))
        return best


class Exhaustive(Recording):
    """Depth-first enumeration of every schedule, one prefix at a time.

    Run the prefix, then asyncio's order; afterwards, the next prefix is found
    by bumping the last answer that still has an untried alternative. When no
    answer can be bumped, every schedule has been run: a pass is then a proof
    for this test, not a sample.
    """

    def __init__(self, prefix: list[int]):
        super().__init__()
        self.prefix = prefix

    def pick(self, ready: list[asyncio.Handle], i: int) -> int:
        return self.prefix[i] if i < len(self.prefix) else 0

    @staticmethod
    def next_prefix(choices: list[int], widths: list[int]) -> list[int] | None:
        for j in range(len(choices) - 1, -1, -1):
            if choices[j] + 1 < widths[j]:
                return choices[:j] + [choices[j] + 1]
        return None


def encode(schedule: list[int]) -> str:
    """A schedule as text a person can paste: answers joined by dots, trailing zeros dropped."""
    trimmed = list(schedule)
    while trimmed and trimmed[-1] == 0:
        trimmed.pop()
    return ".".join(map(str, trimmed)) or "0"


def decode(text: str) -> list[int]:
    text = text.strip()
    if not text:
        return []
    try:
        values = [int(part) for part in text.split(".")]
    except ValueError:
        raise ValueError(f"a schedule is numbers joined by dots, like 0.1.0.2, not {text!r}") from None
    if any(v < 0 for v in values):
        raise ValueError("schedule answers cannot be negative")
    return values
