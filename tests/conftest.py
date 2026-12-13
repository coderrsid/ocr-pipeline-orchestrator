import pytest_asyncio

from app.core.redisx import connect
from app.core.settings import settings


@pytest_asyncio.fixture
async def r():
    c = await connect(settings.redis_url, pool_size=8)
    await c.flushdb()
    yield c
    await c.aclose()
