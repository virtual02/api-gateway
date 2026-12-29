"""Redis 异步客户端单例。限流与熔断的全部共享状态都落在这里。"""

from __future__ import annotations

import redis.asyncio as aioredis
from redis.asyncio import Redis

_client: Redis | None = None


def get_redis(url: str) -> Redis:
    global _client
    if _client is None:
        _client = aioredis.from_url(
            url, decode_responses=True, max_connections=256, protocol=2
        )
    return _client


async def close_redis() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None
