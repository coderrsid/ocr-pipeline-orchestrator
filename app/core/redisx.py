import asyncio

import redis.asyncio as aioredis
from redis.exceptions import BusyLoadingError, ConnectionError


async def connect(url: str, pool_size: int, warm: int = 0, wait_s: float | None = None) -> aioredis.Redis:
    """Return a client once Redis answers PING (waits out startup and AOF loading)."""
    if wait_s is None:
        r = aioredis.from_url(url, max_connections=pool_size, decode_responses=True)
    else:  # exhaustion waits up to wait_s for a free socket instead of raising at once
        r = aioredis.Redis(connection_pool=aioredis.BlockingConnectionPool.from_url(
            url, max_connections=pool_size, timeout=wait_s, decode_responses=True))
    while True:
        try:
            await r.ping()
            break
        except (BusyLoadingError, ConnectionError, OSError):
            await asyncio.sleep(0.2)
    if warm:
        await asyncio.gather(*(r.ping() for _ in range(warm)))  # concurrent pings open `warm` sockets
    return r
