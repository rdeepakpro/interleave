"""The command line, the report, and every example, checked the way a user would run them."""

import io
import os
import re
import shlex
import subprocess
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout

from interleave import explore
from interleave.__main__ import main
from interleave.loop import Deadlock

from .helpers import EXAMPLES, ROOT

import cache  # noqa: E402  (examples are on the path via helpers)
import tickets  # noqa: E402
import tickets_fixed  # noqa: E402
import transfers  # noqa: E402
import transfers_fixed  # noqa: E402


def cli(*args):
    out, err = io.StringIO(), io.StringIO()
    with redirect_stdout(out), redirect_stderr(err):
        code = main(list(args))
    return code, out.getvalue()


class Examples(unittest.TestCase):
    """Each broken example passes under plain asyncio and fails under interleave; each fix is proven."""

    def test_broken_examples_pass_plain_asyncio(self):
        import asyncio

        for fn in (tickets.test_last_seat_is_sold_once, transfers.test_transfers_both_ways, cache.test_one_fetch_per_key):
            with self.subTest(fn.__module__):
                asyncio.run(fn())

    def test_oversold_seat(self):
        f = explore(tickets.test_last_seat_is_sold_once).failure
        self.assertIsInstance(f.shrunk.error, AssertionError)
        self.assertEqual(f.shrunk.forced, 1)

    def test_lock_order_deadlock(self):
        f = explore(transfers.test_transfers_both_ways).failure
        self.assertIsInstance(f.shrunk.error, Deadlock)
        waiting = {name for name, _ in f.shrunk.error.waiting}
        self.assertTrue({"transfer#1", "transfer#2"} <= waiting or {"transfer#1", "later#1"} <= waiting)

    def test_cache_stampede(self):
        f = explore(cache.test_one_fetch_per_key).failure
        self.assertIn("called 2 times", str(f.shrunk.error))

    def test_fixes_are_proven_in_every_schedule(self):
        for fn in (tickets_fixed.test_last_seat_is_sold_once, transfers_fixed.test_transfers_both_ways, cache.test_one_fetch_per_key_shared):
            with self.subTest(fn.__module__ + "." + fn.__name__):
                result = explore(fn, strategy="exhaustive", runs=50_000)
                self.assertTrue(result.ok)
                self.assertTrue(result.exhausted)


class CommandLine(unittest.TestCase):
    def test_exit_code_is_1_on_a_race(self):
        code, out = cli(os.path.join(EXAMPLES, "tickets.py"))
        self.assertEqual(code, 1)
        self.assertIn("one seat, but 2 tickets were sold", out)
        self.assertIn("forced", out)

    def test_exit_code_is_0_when_everything_passes(self):
        code, out = cli(os.path.join(EXAMPLES, "transfers_fixed.py"))
        self.assertEqual(code, 0)
        self.assertIn("passes in every possible schedule", out)

    def test_printed_replay_command_reproduces_the_failure(self):
        _, out = cli(os.path.join(EXAMPLES, "cache.py"))
        command = re.search(r"Replay it exactly\s+(python -m interleave .+)", out).group(1)
        args = shlex.split(command)[3:]
        code, again = cli(*args)
        self.assertEqual(code, 1)
        self.assertIn("called 2 times", again)
        self.assertIn("under schedule", again)

    def test_one_test_by_name(self):
        code, out = cli(os.path.join(EXAMPLES, "cache.py") + "::test_one_fetch_per_key_shared")
        self.assertEqual(code, 0)
        self.assertIn("1 of 1 test passed", out)

    def test_usage_errors_exit_2(self):
        self.assertEqual(cli("no/such/file.py")[0], 2)
        self.assertEqual(cli(os.path.join(EXAMPLES, "cache.py") + "::nope")[0], 2)
        self.assertEqual(cli(os.path.join(EXAMPLES, "cache.py"), "--replay", "0.1")[0], 2)  # two tests in the file
        with self.assertRaises(SystemExit):
            cli(os.path.join(EXAMPLES, "cache.py"), "--replay", "x.y")
        with self.assertRaises(SystemExit):
            cli(os.path.join(EXAMPLES, "cache.py"), "--runs", "0")

    def test_settings_travel_with_the_replay_command(self):
        _, out = cli(os.path.join(EXAMPLES, "tickets.py"), "--patience", "5")
        self.assertIn("--patience 5", out)

    def test_runs_as_a_module_from_a_fresh_process(self):
        proc = subprocess.run(
            [sys.executable, "-m", "interleave", "examples/tickets_fixed.py"],
            cwd=ROOT, capture_output=True, text=True, env={**os.environ, "NO_COLOR": "1"}, timeout=120,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertNotIn("\033[", proc.stdout)
        self.assertEqual(proc.stderr, "")


class Report(unittest.TestCase):
    def test_report_points_at_the_users_code_not_asyncio(self):
        _, out = cli(os.path.join(EXAMPLES, "transfers.py"))
        self.assertIn("async with target.lock:", out)
        self.assertNotIn("asyncio/locks.py", out)
        self.assertNotIn("locks.py", out)

    def test_report_explains_the_slow_call(self):
        _, out = cli(os.path.join(EXAMPLES, "tickets.py"))
        self.assertIn("slower than usual", out)
        self.assertIn("buy › set", out)


if __name__ == "__main__":
    unittest.main()
