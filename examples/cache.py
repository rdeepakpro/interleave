"""A read-through cache in front of a slow, expensive service.

Two requests for the same key at nearly the same time should cost one call
to the service. The cache checks for a stored value, and fetches on a miss;
if the second request arrives while the first is still fetching, both miss,
and the service is called twice (a cache stampede).
"""

import asyncio


class Service:
    def __init__(self):
        self.calls = 0

    async def fetch(self, key: str) -> str:
        self.calls += 1
        await asyncio.sleep(0.1)
        return key.upper()


class Cache:
    def __init__(self, service: Service):
        self.service = service
        self.values: dict[str, str] = {}

    async def get(self, key: str) -> str:
        if key in self.values:
            return self.values[key]
        value = await self.service.fetch(key)
        self.values[key] = value
        return value


class SharedCache(Cache):
    """The fix: the first miss stores a future; later requests await the same one."""

    def __init__(self, service: Service):
        super().__init__(service)
        self.inflight: dict[str, asyncio.Future] = {}

    async def get(self, key: str) -> str:
        if key in self.values:
            return self.values[key]
        if key not in self.inflight:
            self.inflight[key] = asyncio.ensure_future(self.service.fetch(key))
        value = await self.inflight[key]
        self.values[key] = value
        self.inflight.pop(key, None)
        return value


async def request(cache: Cache, key: str, after: float) -> str:
    await asyncio.sleep(after)
    return await cache.get(key)


async def test_one_fetch_per_key():
    service = Service()
    cache = Cache(service)
    await asyncio.gather(request(cache, "a", 0), request(cache, "a", 0.15))
    assert service.calls == 1, f"the service was called {service.calls} times for one key"


async def test_one_fetch_per_key_shared():
    service = Service()
    cache = SharedCache(service)
    await asyncio.gather(request(cache, "a", 0), request(cache, "a", 0.15))
    assert service.calls == 1, f"the service was called {service.calls} times for one key"
