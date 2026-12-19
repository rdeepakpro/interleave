"""Selling the last seats for a show.

Each purchase reads the seats left, then writes the new count. With the
fake database's usual latency the second buyer arrives after the first has
finished, so the ordinary test passes every time. When one database call is
slower than usual, both buyers read the same count and the show is oversold.
"""

import asyncio


class FakeDatabase:
    """An in-memory store whose calls take a while, like a real one."""

    def __init__(self, **rows: int):
        self.rows = dict(rows)

    async def get(self, key: str) -> int:
        value = self.rows[key]
        await asyncio.sleep(0.02)
        return value

    async def set(self, key: str, value: int) -> None:
        await asyncio.sleep(0.02)
        self.rows[key] = value


class BoxOffice:
    def __init__(self, db: FakeDatabase):
        self.db = db
        self.sold = 0

    async def buy(self) -> bool:
        left = await self.db.get("seats")
        if left == 0:
            return False
        await self.db.set("seats", left - 1)
        self.sold += 1
        return True


async def buyer(office: BoxOffice, arrives_after: float) -> bool:
    await asyncio.sleep(arrives_after)
    return await office.buy()


async def test_last_seat_is_sold_once():
    office = BoxOffice(FakeDatabase(seats=1))
    await asyncio.gather(buyer(office, 0), buyer(office, 0.05))
    assert office.sold == 1, f"one seat, but {office.sold} tickets were sold"
