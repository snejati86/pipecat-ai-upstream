"""A virtual-time event loop, and what the turn oracles share."""

import asyncio
import time

from loguru import logger

# Upstream logs what goes wrong in a task instead of raising it.
ERRORS = []
logger.remove()
logger.add(ERRORS.append, level="ERROR")

WALL_BASE = 1000.0


class VirtualLoop(asyncio.SelectorEventLoop):
    """Jumps to the next timer instead of sleeping."""

    def __init__(self):
        super().__init__()
        self.now = 0.0
        self._selector.select = self._select

    def _select(self, timeout):
        if timeout is None:
            raise RuntimeError("deadlock: nothing is scheduled")
        self.now += timeout
        return []

    def time(self):
        return self.now


def run_virtual(coro_fn):
    """Run ``coro_fn(loop)`` in virtual time, with the wall and monotonic clocks following it."""
    loop = VirtualLoop()
    asyncio.set_event_loop(loop)
    real = time.time, time.monotonic
    time.time = lambda: WALL_BASE + loop.now
    time.monotonic = lambda: loop.now
    try:
        return loop.run_until_complete(coro_fn(loop))
    finally:
        time.time, time.monotonic = real


async def settle():
    for _ in range(30):
        await asyncio.sleep(0)
