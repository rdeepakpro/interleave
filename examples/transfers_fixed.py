"""The same transfers, with locks always taken in one global order (by account name)."""

import asyncio

from transfers import Account, audit_log, later


async def transfer(source: Account, target: Account, amount: int) -> None:
    first, second = sorted((source, target), key=lambda a: a.name)
    async with first.lock:
        await audit_log(f"debit {source.name} {amount}")
        async with second.lock:
            source.balance -= amount
            target.balance += amount


async def test_transfers_both_ways():
    alice, bob = Account("alice", 100), Account("bob", 100)
    await asyncio.gather(transfer(alice, bob, 30), later(0.002, transfer(bob, alice, 10)))
    assert (alice.balance, bob.balance) == (80, 120)
