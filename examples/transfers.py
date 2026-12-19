"""Moving money between two accounts, each with its own lock.

A transfer locks the account it takes from, then the one it pays into.
Two transfers in opposite directions can each hold one lock and wait forever
for the other. The ordinary run never shows it: the second transfer arrives
after the first has finished. It takes one slow audit-log write.
"""

import asyncio


class Account:
    def __init__(self, name: str, balance: int):
        self.name = name
        self.balance = balance
        self.lock = asyncio.Lock()


async def audit_log(message: str) -> None:
    await asyncio.sleep(0.001)  # stands in for writing to an audit service


async def transfer(source: Account, target: Account, amount: int) -> None:
    async with source.lock:
        await audit_log(f"debit {source.name} {amount}")
        async with target.lock:
            source.balance -= amount
            target.balance += amount


async def later(delay: float, work):
    await asyncio.sleep(delay)
    await work


async def test_transfers_both_ways():
    alice, bob = Account("alice", 100), Account("bob", 100)
    # Bob's transfer comes in a moment after Alice's, as two requests would.
    await asyncio.gather(transfer(alice, bob, 30), later(0.002, transfer(bob, alice, 10)))
    assert (alice.balance, bob.balance) == (80, 120)
