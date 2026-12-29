"""API Key 鉴权。

Key 优先从 Redis 的 gw:apikeys 哈希读取，因此运营改配额不需要重启网关；
未命中时回落到启动配置，并回填 Redis。被拒绝的请求不会进入转发链路，
不会给后端带来任何流量，这一点在测试里有显式断言。
"""

from __future__ import annotations

from dataclasses import dataclass

from redis.asyncio import Redis

APIKEY_HASH = "gw:apikeys"


@dataclass(slots=True)
class Principal:
    key: str
    plan: str


class Authenticator:
    def __init__(self, redis: Redis, seed: dict[str, str], enabled: bool = True) -> None:
        self._redis = redis
        self._seed = dict(seed)
        self.enabled = enabled

    async def ensure_seeded(self) -> None:
        if not self._seed:
            return
        if await self._redis.exists(APIKEY_HASH):
            return
        await self._redis.hset(APIKEY_HASH, mapping=self._seed)

    async def authenticate(self, api_key: str | None) -> tuple[Principal | None, str]:
        """返回 (身份, 失败原因)。失败原因为空字符串表示通过。"""
        if not self.enabled:
            return Principal(key=api_key or "anonymous", plan="free"), ""

        if not api_key:
            return None, "missing_api_key"

        plan = await self._redis.hget(APIKEY_HASH, api_key)
        if plan is None:
            plan = self._seed.get(api_key)
            if plan is not None:
                await self._redis.hset(APIKEY_HASH, api_key, plan)

        if plan is None:
            return None, "invalid_api_key"

        return Principal(key=api_key, plan=str(plan)), ""
