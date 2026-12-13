import pytest_asyncio

from app.core.redisx import connect
from app.core.settings import settings


@pytest_asyncio.fixture
async def r():
    c = await connect(settings.redis_url.rsplit("/", 1)[0] + "/1", pool_size=8)
    await c.flushdb()
    yield c
    await c.aclose()


@pytest_asyncio.fixture
async def counter():
    from app.api.pagecount import PageCounter
    c = PageCounter()
    await c.start()
    yield c
    await c.stop()
