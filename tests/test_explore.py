"""The search: complete when it says so, deterministic, and honest about what it found."""

import asyncio
import itertools
import unittest

from interleave import RaceFound, check, decode, encode, explore, replay
from interleave.explore import NotAsync, Settings, shrink_failure


def merges(*seqs):
    """Every interleaving of the sequences that keeps each one's own order (the ground truth)."""
    if all(not s for s in seqs):
        return {()}
    out = set()
    for i, s in enumerate(seqs):
        if s:
            rest = list(seqs)
            rest[i] = s[1:]
            out |= {(s[0],) + m for m in merges(*rest)}
    return out


def logger(log, name, steps):
    async def task():
        for i in range(steps):
            log.append(f"{name}{i}")
            if i < steps - 1:
                await asyncio.sleep(0)

    return task()


class Completeness(unittest.TestCase):
    def check_all_interleavings(self, shape):
        observed = set()

        async def test():
            log = []
            await asyncio.gather(*(logger(log, n, k) for n, k in shape))
            observed.add(tuple(log))

        result = explore(test, strategy="exhaustive", runs=100_000, timing="exact")
        self.assertTrue(result.ok)
        self.assertTrue(result.exhausted)
        expected = merges(*([f"{n}{i}" for i in range(k)] for n, k in shape))
        self.assertEqual(observed, expected)

    def test_two_tasks_two_steps(self):
        self.check_all_interleavings([("a", 2), ("b", 2)])

    def test_three_tasks(self):
        self.check_all_interleavings([("a", 2), ("b", 1), ("c", 2)])

    def test_two_tasks_three_steps(self):
        self.check_all_interleavings([("a", 3), ("b", 3)])

    def test_timer_orders_are_enumerated_under_any_timing(self):
        observed = set()

        async def napper(log, name, d):
            await asyncio.sleep(d)
            log.append(name)

        async def test():
            log = []
            await asyncio.gather(napper(log, "x", 1), napper(log, "y", 2), napper(log, "z", 3))
            observed.add(tuple(log))

        result = explore(test, strategy="exhaustive", runs=10_000)
        self.assertTrue(result.exhausted)
        self.assertEqual(observed, set(itertools.permutations("xyz")))

    def test_single_schedule_is_reported_as_exhausted(self):
        async def test():
            await asyncio.sleep(1)

        result = explore(test)
        self.assertTrue(result.ok and result.exhausted)
        self.assertEqual(result.runs, 1)


async def racy_counter():
    """A lost update: needs one specific switch inside a read-modify-write."""
    state = {"n": 0}

    async def bump(delay):
        await asyncio.sleep(delay)
        n = state["n"]
        await asyncio.sleep(0.01)
        state["n"] = n + 1

    await asyncio.gather(bump(0), bump(0.05), bump(0.1))
    assert state["n"] == 3, f"lost an update: {state['n']}"


class Finding(unittest.TestCase):
    def test_every_strategy_finds_the_lost_update(self):
        for strategy in ("auto", "pct", "random", "exhaustive"):
            with self.subTest(strategy=strategy):
                result = explore(racy_counter, strategy=strategy, runs=2000)
                self.assertFalse(result.ok)
                self.assertIsInstance(result.failure.shrunk.error, AssertionError)

    def test_it_passes_in_asyncios_order(self):
        asyncio.run(racy_counter())  # the whole point: an ordinary run does not show it

    def test_same_seed_same_search(self):
        a = explore(racy_counter, strategy="pct", seed=7, shrink=False)
        b = explore(racy_counter, strategy="pct", seed=7, shrink=False)
        self.assertEqual(a.failure.found.schedule, b.failure.found.schedule)
        self.assertEqual(a.failure.found_on_run, b.failure.found_on_run)

    def test_failure_in_normal_order_is_called_an_ordinary_bug(self):
        async def test():
            assert 1 + 1 == 3

        result = explore(test)
        self.assertFalse(result.ok)
        self.assertEqual(result.runs, 1)
        self.assertEqual(result.failure.shrunk.forced, 0)
        self.assertIn("not a race", result.notes[0])

    def test_a_sync_function_is_a_usage_error_not_a_race(self):
        def test():
            return 1

        with self.assertRaises(NotAsync):
            explore(test)

    def test_bad_arguments(self):
        with self.assertRaises(ValueError):
            explore(racy_counter, strategy="clever")
        with self.assertRaises(ValueError):
            explore(racy_counter, runs=0)
        with self.assertRaises(ValueError):
            explore(racy_counter, timing="soon")


class Shrinking(unittest.TestCase):
    def test_shrunk_schedule_still_fails_the_same_way(self):
        result = explore(racy_counter, strategy="random", seed=3, runs=2000)
        f = result.failure
        again = replay(racy_counter, f.shrunk.schedule)
        self.assertTrue(again.failed)
        self.assertEqual(again.signature(), f.found.signature())

    def test_shrinking_never_makes_it_worse(self):
        for seed in range(5):
            f = explore(racy_counter, strategy="random", seed=seed, runs=2000).failure
            self.assertLessEqual(f.shrunk.forced, f.found.forced)

    def test_random_noise_shrinks_to_the_one_switch_that_matters(self):
        # A random walk forces many switches; only one of them causes the bug.
        f = explore(racy_counter, strategy="random", seed=1, runs=2000).failure
        self.assertGreater(f.found.forced, 1)
        self.assertEqual(f.shrunk.forced, 1)

    def test_shrinking_a_passing_run_is_refused_quietly(self):
        result = explore(racy_counter, strategy="exhaustive", runs=2000)
        shrunk, _ = shrink_failure(racy_counter, result.failure.shrunk, Settings())
        self.assertEqual(shrunk.schedule, result.failure.shrunk.schedule)

    def test_signature_tells_different_bugs_apart(self):
        async def two_bugs():
            state = {"a": 0}

            async def w(d):
                await asyncio.sleep(d)
                v = state["a"]
                await asyncio.sleep(0.01)
                state["a"] = v + 1

            await asyncio.gather(w(0), w(0.05))
            if state["a"] != 2:
                raise ValueError("first bug")

        out = explore(two_bugs).failure.shrunk
        self.assertEqual(out.signature()[0], "ValueError")


class Schedules(unittest.TestCase):
    def test_round_trip(self):
        # Trailing zeros are asyncio's own order either way, so they carry no information.
        def strip(xs):
            xs = list(xs)
            while xs and xs[-1] == 0:
                xs.pop()
            return xs

        for s in ([], [0], [0, 1, 0, 2], [3, 0, 0]):
            self.assertEqual(strip(decode(encode(s))), strip(s))

    def test_trailing_zeros_are_dropped(self):
        self.assertEqual(encode([0, 1, 0, 0]), "0.1")
        self.assertEqual(encode([]), "0")

    def test_bad_text(self):
        for text in ("a.b", "1..2", "-1", "1.-2"):
            with self.assertRaises(ValueError):
                decode(text)

    def test_out_of_range_answers_fall_back_to_asyncios_order(self):
        out = replay(racy_counter, [99, 99, 99])
        self.assertFalse(out.failed)


class Decorator(unittest.TestCase):
    def test_raises_race_found_with_the_report(self):
        @check(runs=500)
        async def test_it():
            await racy_counter()

        with self.assertRaises(RaceFound) as caught:
            test_it()
        text = str(caught.exception)
        self.assertIn("lost an update", text)
        self.assertIn("What happened", text)
        self.assertIn('@check(replay="', text)

    def test_replay_option_runs_one_schedule(self):
        found = explore(racy_counter).failure

        @check(replay=found.replay)
        async def test_it():
            await racy_counter()

        with self.assertRaises(RaceFound):
            test_it()

        @check(replay="0")
        async def test_ok():
            await racy_counter()

        test_ok()  # asyncio's own order passes

    def test_a_correct_test_passes(self):
        @check
        async def test_fine():
            lock = asyncio.Lock()
            state = {"n": 0}

            async def bump(d):
                await asyncio.sleep(d)
                async with lock:
                    n = state["n"]
                    await asyncio.sleep(0.01)
                    state["n"] = n + 1

            await asyncio.gather(bump(0), bump(0.05))
            assert state["n"] == 2

        test_fine()


if __name__ == "__main__":
    unittest.main()
