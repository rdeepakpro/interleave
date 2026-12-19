import asyncio
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXAMPLES = os.path.join(ROOT, "examples")
if EXAMPLES not in sys.path:
    sys.path.insert(0, EXAMPLES)

from interleave.choosers import Recording, Scripted  # noqa: E402
from interleave.loop import ControlledLoop  # noqa: E402


def run(coro_fn, chooser=None, **kw):
    """Run an async function on a fresh controlled loop and return (result, loop)."""
    loop = ControlledLoop(chooser or Scripted([]), **kw)
    try:
        return loop.run_until_complete(loop.create_task(coro_fn())), loop
    finally:
        loop.close()


async def yields(n):
    for _ in range(n):
        await asyncio.sleep(0)
