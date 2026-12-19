"""The controlled loop must behave like asyncio wherever it is not deliberately different."""

import asyncio
import unittest

from interleave.choosers import Scripted
from interleave.loop import ControlledLoop, Deadlock, StepLimit, UnsupportedIO

from .helpers import run


class Basics(unittest.TestCase):
    def test_returns_the_coroutine_result(self):
        async def main():
            return 42

        self.assertEqual(run(main)[0], 42)

    def test_exceptions_propagate(self):
        async def main():
            raise KeyError("boom")

        with self.assertRaises(KeyError):
            run(main)

    def test_default_order_matches_asyncio(self):
        async def worker(log, name):
            for i in range(3):
                log.append(f"{name}{i}")
                await asyncio.sleep(0)

        async def main():
            log = []
            await asyncio.gather(worker(log, "a"), worker(log, "b"), worker(log, "c"))
            return log

        ours, _ = run(main)
        theirs = asyncio.run(main())
        self.assertEqual(ours, theirs)

    def test_loop_is_the_running_loop_inside_tasks(self):
        async def main():
            return asyncio.get_running_loop()

        result, loop = run(main)
        self.assertIs(result, loop)

    def test_tasks_are_named_after_their_coroutine(self):
        async def fetch():
            return asyncio.current_task().get_name()

        async def main():
            return await asyncio.gather(fetch(), fetch())

        self.assertEqual(run(main)[0], ["fetch#1", "fetch#2"])


class VirtualTime(unittest.TestCase):
    def test_an_hour_of_sleep_takes_no_time(self):
        async def main():
            loop = asyncio.get_running_loop()
            await asyncio.sleep(3600)
            return loop.time()

        self.assertEqual(run(main)[0], 3600)

    def test_exact_timing_fires_timers_in_deadline_order(self):
        async def napper(log, d):
            await asyncio.sleep(d)
            log.append(d)

        async def main():
            log = []
            await asyncio.gather(napper(log, 3), napper(log, 1), napper(log, 2))
            return log

        # A chooser that always picks the last option would scramble any order it was offered.
        class Contrary(Scripted):
            def pick(self, ready, i):
                return len(ready) - 1

        self.assertEqual(run(main, Contrary([]), timing="exact")[0], [1, 2, 3])

    def test_any_timing_lets_a_later_timer_fire_first(self):
        async def napper(log, d):
            await asyncio.sleep(d)
            log.append(d)

        async def main():
            log = []
            await asyncio.gather(napper(log, 1), napper(log, 2))
            return log

        import itertools

        orders = {tuple(run(main, Scripted(list(s)))[0]) for s in itertools.product((0, 1), repeat=4)}
        self.assertEqual(orders, {(1, 2), (2, 1)})

    def test_clock_never_runs_backwards(self):
        async def main():
            loop = asyncio.get_running_loop()
            seen = []

            async def napper(d):
                await asyncio.sleep(d)
                seen.append(loop.time())

            await asyncio.gather(napper(5), napper(1))
            return seen

        seen, _ = run(main, Scripted([0, 0, 1]))
        self.assertEqual(seen, sorted(seen))

    def test_timeouts_work(self):
        async def main():
            try:
                async with asyncio.timeout(1):
                    await asyncio.sleep(10)
            except TimeoutError:
                return "timed out"

        self.assertEqual(run(main, timing="exact")[0], "timed out")

    def test_wait_for_and_cancellation(self):
        async def main():
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(asyncio.sleep(5), timeout=1)
            task = asyncio.ensure_future(asyncio.sleep(5))
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            return asyncio.get_running_loop().time()

        self.assertEqual(run(main, timing="exact")[0], 1)


class Primitives(unittest.TestCase):
    """asyncio's own synchronisation primitives run unmodified on the loop."""

    def test_lock_semaphore_event_queue_taskgroup(self):
        async def main():
            lock, sem, event, queue = asyncio.Lock(), asyncio.Semaphore(2), asyncio.Event(), asyncio.Queue()
            out = []

            async def producer():
                for i in range(3):
                    await queue.put(i)
                await queue.put(None)

            async def consumer():
                while (item := await queue.get()) is not None:
                    async with lock, sem:
                        out.append(item)
                event.set()

            async with asyncio.TaskGroup() as tg:
                tg.create_task(producer())
                tg.create_task(consumer())
            await event.wait()
            return out

        self.assertEqual(run(main)[0], [0, 1, 2])

    def test_shield_and_condition(self):
        async def main():
            cond = asyncio.Condition()
            ready = []

            async def waiter():
                async with cond:
                    await cond.wait_for(lambda: ready)
                return ready[0]

            async def notifier():
                await asyncio.sleep(1)
                async with cond:
                    ready.append("go")
                    cond.notify_all()

            return await asyncio.gather(asyncio.shield(waiter()), notifier())

        self.assertEqual(run(main)[0], ["go", None])


class Failures(unittest.TestCase):
    def test_deadlock_names_every_waiting_task(self):
        async def main():
            a, b = asyncio.Lock(), asyncio.Lock()

            async def one():
                async with a:
                    await asyncio.sleep(0)
                    async with b:
                        pass

            async def two():
                async with b:
                    await asyncio.sleep(0)
                    async with a:
                        pass

            await asyncio.gather(one(), two())

        with self.assertRaises(Deadlock) as caught:
            run(main)
        names = {name for name, _ in caught.exception.waiting}
        self.assertTrue({"one#1", "two#1"} <= names)
        # Each is located at its own line, in this file, not inside asyncio.
        for name, loc in caught.exception.waiting:
            if name in ("one#1", "two#1"):
                self.assertTrue(loc.filename.endswith("test_loop.py"))
                self.assertIn("async with", loc.source)

    def test_step_limit_catches_a_spin(self):
        async def main():
            while True:
                await asyncio.sleep(0)

        with self.assertRaises(StepLimit):
            run(main, max_steps=500)

    def test_unhandled_background_exception_is_recorded(self):
        async def crash():
            raise ValueError("lost")

        async def main():
            asyncio.ensure_future(crash())
            await asyncio.sleep(1)

        _, loop = run(main)
        self.assertTrue(any(isinstance(e, ValueError) for e in loop.unretrieved()))

    def test_threads_are_refused_with_a_clear_message(self):
        async def main():
            await asyncio.to_thread(print, "hi")

        with self.assertRaises(UnsupportedIO) as caught:
            run(main)
        self.assertIn("async fake", str(caught.exception))

    def test_sockets_are_refused(self):
        async def main():
            await asyncio.open_connection("example.com", 80)

        with self.assertRaises(UnsupportedIO):
            run(main)

    def test_bad_timing_value(self):
        with self.assertRaises(ValueError):
            ControlledLoop(Scripted([]), timing="sometimes")


class Fairness(unittest.TestCase):
    def test_a_chooser_cannot_starve_a_task_forever(self):
        """Even a chooser that always skips the oldest callback lets it run after `patience` skips."""

        class Starve(Scripted):
            def pick(self, ready, i):
                return len(ready) - 1

        async def main():
            stop = False

            async def spinner():
                while not stop:
                    await asyncio.sleep(0)

            async def stopper():
                nonlocal stop
                stop = True

            await asyncio.gather(spinner(), stopper())
            return "done"

        self.assertEqual(run(main, Starve([]), patience=3, max_steps=2000)[0], "done")


if __name__ == "__main__":
    unittest.main()
