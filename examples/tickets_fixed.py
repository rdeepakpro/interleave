"""The box office with the read and the write in one critical section."""

import asyncio

from tickets import FakeDatabase


class BoxOffice:
    def __init__(self, db: FakeDatabase):
        self.db = db
        self.sold = 0
        self.lock = asyncio.Lock()

    async def buy(self) -> bool:
        async with self.lock:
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
