"""python -m interleave FILE[::TEST] ... : explore every async test_* function in each file."""

from __future__ import annotations

import argparse
import importlib.util
import inspect
import os
import shlex
import sys
from types import ModuleType
from typing import Any, Callable

from .choosers import decode
from .explore import STRATEGIES, Failure, Result, Settings, explore, replay
from .report import Style, describe, use_colour


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m interleave",
        description="Run async tests under many task orderings and report the shortest one that breaks them.",
    )
    parser.add_argument("targets", nargs="+", metavar="FILE[::TEST]", help="a Python file, or one test in it")
    parser.add_argument("--runs", type=int, default=1000, help="schedules to try per test (default 1000)")
    parser.add_argument("--strategy", choices=STRATEGIES, default="auto", help="auto (default: every schedule if affordable, else PCT), pct, random, exhaustive")
    parser.add_argument("--seed", type=int, default=0, help="random seed, for reproducible searches (default 0)")
    parser.add_argument("--depth", type=int, default=2, help="PCT bug depth: ordering constraints to aim for (default 2)")
    parser.add_argument("--timing", choices=("any", "exact"), default="any", help="any: waits may end in any order (default); exact: deadlines are honoured")
    parser.add_argument("--patience", type=int, default=3, help="times the first in line may be passed over (default 3)")
    parser.add_argument("--max-steps", type=int, default=20_000, help="step budget per run before reporting a livelock")
    parser.add_argument("--replay", metavar="SCHEDULE", help="run one schedule (as printed in a report) instead of searching")
    args = parser.parse_args(argv)

    if args.runs < 1:
        parser.error("--runs must be at least 1")
    try:
        schedule = decode(args.replay) if args.replay is not None else None
    except ValueError as exc:
        parser.error(str(exc))

    try:
        tests = [t for target in args.targets for t in collect(target)]
    except (OSError, LookupError, SyntaxError, ImportError) as exc:
        print(f"interleave: {exc}", file=sys.stderr)
        return 2
    if not tests:
        print("interleave: no async test_* functions found", file=sys.stderr)
        return 2
    if schedule is not None and len(tests) != 1:
        print("interleave: --replay needs exactly one test; name it as FILE::TEST", file=sys.stderr)
        return 2

    style = Style(use_colour(sys.stdout))
    settings = Settings(args.max_steps, args.timing, args.patience)
    failed = 0
    for path, name, fn in tests:
        if schedule is not None:
            outcome = replay(fn, schedule, settings)
            result = Result(name, "replay", 0, 1, 1, 0.0, Failure(outcome, outcome, 1, 0) if outcome.failed else None, settings=settings)
            if outcome.failed:
                print(describe(result, None, style))
            else:
                print(f"{style.green('✓')} {style.bold(name)}  passes under schedule {args.replay}")
            failed += outcome.failed
            continue
        result = explore(fn, runs=args.runs, strategy=args.strategy, seed=args.seed, depth=args.depth,
                         timing=args.timing, patience=args.patience, max_steps=args.max_steps, name=name)
        print(describe(result, replay_command(path, name, result), style))
        print()
        failed += not result.ok
    total = len(tests)
    summary = f"{total - failed} of {total} test{'s' if total != 1 else ''} passed"
    print(style.bold(summary) if not failed else style.red(summary))
    return 1 if failed else 0


def replay_command(path: str, name: str, result: Result) -> str | None:
    if result.failure is None:
        return None
    parts = ["python", "-m", "interleave", f"{path}::{name}", "--replay", result.failure.replay]
    s = result.settings
    # Replays must use the run's own settings, or the schedule means something else.
    if s.timing != "any":
        parts += ["--timing", s.timing]
    if s.patience != 3:
        parts += ["--patience", str(s.patience)]
    if s.max_steps != 20_000:
        parts += ["--max-steps", str(s.max_steps)]
    return shlex.join(parts)


def collect(target: str) -> list[tuple[str, str, Callable[[], Any]]]:
    path, _, only = target.partition("::")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"no such file: {path}")
    module = load(path)
    found = []
    for name, obj in vars(module).items():
        if only and name != only:
            continue
        if not only and not name.startswith("test"):
            continue
        fn = getattr(obj, "__interleave_test__", obj)
        if inspect.iscoroutinefunction(fn) and getattr(fn, "__module__", None) == module.__name__:
            if inspect.signature(fn).parameters:
                raise LookupError(f"{path}::{name} takes arguments; an interleave test builds its own state and takes none")
            found.append((path, name, fn))
    if only and not found:
        raise LookupError(f"no async function {only!r} in {path}")
    return found


def load(path: str) -> ModuleType:
    directory = os.path.dirname(os.path.abspath(path))
    if directory not in sys.path:
        sys.path.insert(0, directory)  # so the file can import its neighbours, as it would under pytest
    name = "interleave_target_" + os.path.splitext(os.path.basename(path))[0]
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot import {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


if __name__ == "__main__":
    sys.exit(main())
