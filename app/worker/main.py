import asyncio

from app.core import log
from app.core.redisx import connect
from app.core.settings import settings


async def main():
    log.bind(worker=settings.worker)
    await connect(settings.redis_url, pool_size=16)
    log.get().info("worker_ready")
    await asyncio.Event().wait()  # later tasks start the loops here


if __name__ == "__main__":
    asyncio.run(main())
