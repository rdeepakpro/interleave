"""A deterministic asyncio event loop that lets a chooser decide what runs next.

asyncio's own loop runs ready callbacks in the order they became ready, so
any test of concurrent code exercises one ordering out of many, and which one
depends on timing. This loop makes the ordering an input: whenever more than
one callback is ready, it asks a chooser which to run. The same choices always
give the same run, which is what makes a failure replayable.

Time is virtual. ``asyncio.sleep(30)`` costs nothing: when nothing is ready,
the clock jumps to the next timer. Timeouts, retries and backoff therefore run
instantly and identically every time.

Timing is a choice too. With ``timing="any"`` (the default) a sleep stands for
"this takes a while": when nothing is ready, *any* pending timer may fire
next, not just the earliest. That is how real races hide, in a database call
that is usually fast and once in a while is not. ``timing="exact"`` keeps
timers in deadline order, for code whose correctness rests on real deadlines.

Two fairness rules keep exploration from inventing livelocks: the oldest ready
callback, and the earliest timer, can each be passed over only ``patience``
times before they must run. A scheduler that starves a task forever is not a
schedule any real event loop would produce.

Only the loop API that coroutines, tasks, futures and asyncio's
synchronisation primitives need is implemented. Real I/O (sockets,
subprocesses, threads) is refused with a clear error: talking to the outside
world would bring back the nondeterminism this loop exists to remove.
"""

from __future__ import annotations

import asyncio
import contextvars
import heapq
import itertools
from dataclasses import dataclass
from typing import Any, Callable, Protocol

from .where import Location, locate_task


class Chooser(Protocol):
    def choose(self, ready: list[asyncio.Handle], loop: ControlledLoop) -> int:
        """Pick the index of the ready callback to run next (only asked when there are two or more)."""
        ...


class Deadlock(Exception):
    """Every task is waiting and nothing can wake any of them."""

    def __init__(self, waiting: list[tuple[str, Location | None]]):
        self.waiting = waiting
        where = "; ".join(f"{name} at {loc}" if loc else name for name, loc in waiting)
        super().__init__(f"deadlock: every task is waiting ({where})")


class StepLimit(Exception):
    """The run went on longer than the step budget: a livelock, or a test that needs a bigger budget."""

    def __init__(self, steps: int):
        super().__init__(f"did not finish within {steps} steps (a livelock, or raise max_steps)")


class UnsupportedIO(RuntimeError):
    pass


@dataclass
class Step:
    """One callback the loop ran: which task it belonged to, and where that task was before and after."""

    index: int
    owner: str
    before: Location | None
    after: Location | None
    #: True when this step was one of several that could have run.
    contested: bool
    #: The chooser's answer at this step (0 is asyncio's own order).
    choice: int
    time: float
    #: True when this step was a timer firing (time passed), not an immediate callback.
    timer: bool = False
    #: What was ahead in line and got passed over by this step: (owner, where it was waiting).
    overtook: tuple[tuple[str, Location | None], ...] = ()


def owner_of(handle: asyncio.Handle) -> asyncio.Task | None:
    """The task a callback will resume, if it resumes one.

    Task steps and wake-ups are scheduled as bound methods of the task
    (in both the C and pure-Python implementations), so the callback's
    ``__self__`` is the task itself. A timer set by ``asyncio.sleep`` resolves
    a future instead; the task waiting on that future is its owner.
    """
    callback = getattr(handle, "_callback", None)
    target = getattr(callback, "__self__", None)
    if isinstance(target, asyncio.Task):
        return target
    for arg in getattr(handle, "_args", None) or ():
        if isinstance(arg, asyncio.Future):
            for cb, _ctx in getattr(arg, "_callbacks", None) or ():
                waiter = getattr(cb, "__self__", None)
                if isinstance(waiter, asyncio.Task):
                    return waiter
    return None


class ControlledLoop(asyncio.AbstractEventLoop):
    def __init__(self, chooser: Chooser, max_steps: int = 20_000, timing: str = "any", patience: int = 3):
        if timing not in ("any", "exact"):
            raise ValueError(f'timing must be "any" or "exact", not {timing!r}')
        self._chooser = chooser
        self._max_steps = max_steps
        self._timing = timing
        self._patience = max(0, patience)
        #: How many times each handle has been passed over while it was first in line.
        self._skipped: dict[int, int] = {}
        self._ready: list[asyncio.Handle] = []
        self._timers: list[tuple[float, int, asyncio.TimerHandle]] = []
        self._seq = itertools.count()
        self._time = 0.0
        self._running = False
        self._closed = False
        self._debug = False
        self._tasks: list[asyncio.Task] = []
        self._names: dict[str, int] = {}
        self.trace: list[Step] = []
        #: Exceptions nobody awaited: a crashed background task is a failure, not noise.
        self.unhandled: list[BaseException] = []

    # --- clock and scheduling ---------------------------------------------

    def time(self) -> float:
        return self._time

    def call_soon(self, callback: Callable[..., Any], *args: Any, context: contextvars.Context | None = None) -> asyncio.Handle:
        self._check_closed()
        handle = asyncio.Handle(callback, args, self, context)
        self._ready.append(handle)
        return handle

    def call_soon_threadsafe(self, callback: Callable[..., Any], *args: Any, context: contextvars.Context | None = None) -> asyncio.Handle:
        # There is only ever one thread here; this exists because futures call it.
        return self.call_soon(callback, *args, context=context)

    def call_at(self, when: float, callback: Callable[..., Any], *args: Any, context: contextvars.Context | None = None) -> asyncio.TimerHandle:
        self._check_closed()
        handle = asyncio.TimerHandle(when, callback, args, self, context)
        heapq.heappush(self._timers, (when, next(self._seq), handle))
        return handle

    def call_later(self, delay: float, callback: Callable[..., Any], *args: Any, context: contextvars.Context | None = None) -> asyncio.TimerHandle:
        return self.call_at(self._time + max(0.0, delay), callback, *args, context=context)

    def _timer_handle_cancelled(self, handle: asyncio.TimerHandle) -> None:
        # Cancelled timers are skipped when they reach the front of the heap.
        pass

    def create_future(self) -> asyncio.Future:
        return asyncio.Future(loop=self)

    def create_task(self, coro: Any, *, name: str | None = None, context: contextvars.Context | None = None, **kwargs: Any) -> asyncio.Task:
        self._check_closed()
        # Name tasks by their coroutine, numbered, so a report reads "withdraw#2" not "Task-7".
        if name is None:
            base = (getattr(coro, "__qualname__", None) or getattr(coro, "__name__", None) or "task").split(".")[-1]
            self._names[base] = self._names.get(base, 0) + 1
            name = f"{base}#{self._names[base]}"
        task = asyncio.Task(coro, loop=self, name=name, context=context, **kwargs)
        self._tasks.append(task)
        return task

    # --- running -----------------------------------------------------------

    def run_until_complete(self, future: Any) -> Any:
        self._check_closed()
        if self._running:
            raise RuntimeError("this loop is already running")
        fut = asyncio.ensure_future(future, loop=self)
        self._running = True
        asyncio.events._set_running_loop(self)
        try:
            while not fut.done():
                self._run_once(fut)
        finally:
            self._running = False
            asyncio.events._set_running_loop(None)
        return fut.result()

    def _run_once(self, main: asyncio.Future) -> None:
        if len(self.trace) >= self._max_steps:
            raise StepLimit(self._max_steps)
        self._ready = [h for h in self._ready if not h.cancelled()]
        if self._ready:
            pool, from_timers = self._ready, False
        else:
            pool, from_timers = self._timer_candidates(main), True

        choice = self._decide(pool)
        overtook = tuple(_label(h) for h in pool[:choice])
        handle = pool.pop(choice) if not from_timers else pool[choice]
        if from_timers:
            self._timers = [t for t in self._timers if t[2] is not handle]
            heapq.heapify(self._timers)
            self._time = max(self._time, handle.when())

        task = owner_of(handle)
        before = locate_task(task) if task else None
        handle._run()
        after = locate_task(task) if task else None
        owner = task.get_name() if task else _describe(handle)
        self.trace.append(Step(len(self.trace), owner, before, after, len(pool) > 1, choice, self._time, from_timers, overtook))

    def _decide(self, pool: list[asyncio.Handle]) -> int:
        """Ask the chooser, unless there is no choice or the first in line has waited long enough."""
        first = pool[0]
        if len(pool) == 1 or self._skipped.get(id(first), 0) >= self._patience:
            self._skipped.pop(id(first), None)
            return 0
        choice = self._chooser.choose(pool, self)
        if not 0 <= choice < len(pool):
            choice = 0
        if choice != 0:
            self._skipped[id(first)] = self._skipped.get(id(first), 0) + 1
        else:
            self._skipped.pop(id(first), None)
        return choice

    def _timer_candidates(self, main: asyncio.Future) -> list[asyncio.Handle]:
        """Timers that may fire next, earliest first: all of them, or only the earliest deadline."""
        self._timers = [t for t in self._timers if not t[2].cancelled()]
        heapq.heapify(self._timers)
        if not self._timers:
            raise Deadlock(self._waiting(main))
        ordered = [t[2] for t in sorted(self._timers)]
        if self._timing == "exact":
            soonest = ordered[0].when()
            ordered = [h for h in ordered if h.when() == soonest]
        return ordered

    def _waiting(self, main: asyncio.Future) -> list[tuple[str, Location | None]]:
        tasks = [t for t in self._tasks if not t.done()]
        return [(t.get_name(), locate_task(t)) for t in tasks]

    def unretrieved(self) -> list[BaseException]:
        """Exceptions of finished tasks that nobody awaited or asked for.

        asyncio only logs these when the task is garbage-collected, long after
        the test has passed. Here they are collected at the end of the run.
        """
        found = []
        for task in self._tasks:
            # `_log_traceback` is how both Task implementations track "never retrieved";
            # reading it before calling exception() avoids clearing it.
            if task.done() and not task.cancelled() and getattr(task, "_log_traceback", False):
                exc = task.exception()
                if exc is not None:
                    found.append(exc)
        return found

    def pending_tasks(self) -> list[asyncio.Task]:
        return [t for t in self._tasks if not t.done()]

    # --- loop state --------------------------------------------------------

    def is_running(self) -> bool:
        return self._running

    def is_closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        """Cancel and drain whatever is still pending, then close.

        A run that ended in a failure leaves tasks suspended mid-await. Left
        alone, they would be finalised later by the garbage collector, run
        their ``finally`` blocks against a closed loop and print errors that
        have nothing to do with the test.
        """
        if self._closed:
            return
        if not self._running:
            pending = self.pending_tasks()
            for task in pending:
                task.cancel()
            if pending:
                try:
                    self.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                except BaseException:  # noqa: BLE001 - best effort; the run's own result is already recorded
                    pass
        self._ready.clear()
        self._timers.clear()
        self._closed = True

    def stop(self) -> None:
        raise RuntimeError("interleave runs one test coroutine to completion; stop() is not supported")

    def run_forever(self) -> None:
        raise RuntimeError("interleave runs one test coroutine to completion; run_forever() is not supported")

    def get_debug(self) -> bool:
        return self._debug

    def set_debug(self, enabled: bool) -> None:
        self._debug = enabled

    def call_exception_handler(self, context: dict[str, Any]) -> None:
        exc = context.get("exception")
        if exc is not None:
            self.unhandled.append(exc)

    def default_exception_handler(self, context: dict[str, Any]) -> None:
        self.call_exception_handler(context)

    def get_exception_handler(self) -> None:
        return None

    def set_exception_handler(self, handler: Any) -> None:
        raise RuntimeError("interleave collects unhandled exceptions itself, as test failures")

    def get_task_factory(self) -> None:
        return None

    async def shutdown_asyncgens(self) -> None:
        return None

    async def shutdown_default_executor(self, timeout: float | None = None) -> None:
        return None

    def _check_closed(self) -> None:
        if self._closed:
            raise RuntimeError("event loop is closed")

    # --- the outside world is out of scope ---------------------------------

    def run_in_executor(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedIO("threads (run_in_executor, asyncio.to_thread) run outside the controlled schedule; replace them with an async fake in the test")

    def _refuse(self, *args: Any, **kwargs: Any) -> Any:
        raise UnsupportedIO("real I/O (sockets, files, subprocesses, signals) is outside the controlled schedule; replace it with an async fake in the test")

    create_connection = create_server = create_datagram_endpoint = _refuse
    create_unix_connection = create_unix_server = getaddrinfo = getnameinfo = _refuse
    sock_recv = sock_sendall = sock_connect = sock_accept = _refuse
    subprocess_exec = subprocess_shell = add_reader = add_writer = add_signal_handler = _refuse


def _label(handle: asyncio.Handle) -> tuple[str, Location | None]:
    task = owner_of(handle)
    return (task.get_name(), locate_task(task)) if task else (_describe(handle), None)


def _describe(handle: asyncio.Handle) -> str:
    callback = getattr(handle, "_callback", None)
    name = getattr(callback, "__qualname__", None) or getattr(callback, "__name__", None) or "callback"
    return f"<{name}>"
