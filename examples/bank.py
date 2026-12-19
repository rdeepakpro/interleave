"""A bank account with a check-then-act race: two withdrawals can both pass the balance check."""

import asyncio


class Account:
    def __init__(self, balance: int):
        self.balance = balance

    async def withdraw(self, amount: int) -> bool:
        if self.balance >= amount:
            await asyncio.sleep(0)  # e.g. a fraud check or a database round trip
            self.balance -= amount
            return True
        return False


async def test_two_withdrawals():
    account = Account(100)
    await asyncio.gather(account.withdraw(80), account.withdraw(80))
    assert account.balance >= 0, f"balance went negative: {account.balance}"
