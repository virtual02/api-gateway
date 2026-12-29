"""分布式限流器：三种算法共用同一套 Redis Lua 原子脚本。

设计要点：
- 判定与扣减在 Lua 里一次完成，读改写之间没有网络往返缺口，多实例共享同一份计数也不会超发。
- 固定窗口的 key 在 Python 侧按窗口编号拼接，保证同一路由的所有 key 落在同一个 slot，
  换成 Redis Cluster 时不需要额外改造。
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from pathlib import Path

from redis.asyncio import Redis

LUA_DIR = Path(__file__).resolve().parent / "lua"

ALGORITHMS = ("token_bucket", "sliding_window", "fixed_window", "idle")


@dataclass(slots=True)
class Decision:
    allowed: bool
    limit: int
    remaining: int
    retry_after_ms: int
    algorithm: str

    @property
    def retry_after_s(self) -> int:
        return max(1, (self.retry_after_ms + 999) // 1000)


class RateLimiter:
    """按 (路由, 调用方) 维度限流。所有状态存在 Redis，进程重启不丢。"""

    WINDOW_MS = 1000

    def __init__(self, redis: Redis) -> None:
        self._redis = redis
        self._token_bucket = redis.register_script((LUA_DIR / "token_bucket.lua").read_text("utf-8"))
        self._sliding_window = redis.register_script(
            (LUA_DIR / "sliding_window.lua").read_text("utf-8")
        )
        self._fixed_window = redis.register_script((LUA_DIR / "fixed_window.lua").read_text("utf-8"))

    async def acquire(
        self,
        key: str,
        rate: int,
        burst: int,
        algorithm: str = "token_bucket",
        cost: int = 1,
        now_ms: int | None = None,
    ) -> Decision:
        if algorithm == "idle" or rate <= 0:
            return Decision(True, 0, 0, 0, "idle")

        now = int(time.time() * 1000) if now_ms is None else now_ms

        if algorithm == "token_bucket":
            allowed, remaining, retry_after = await self._token_bucket(
                keys=[key], args=[rate, burst, now, cost], client=self._redis
            )
            return Decision(bool(allowed), burst, int(remaining), int(retry_after), algorithm)

        if algorithm == "sliding_window":
            member = f"{now}-{uuid.uuid4().hex[:8]}"
            allowed, used, retry_after = await self._sliding_window(
                keys=[key],
                args=[rate, self.WINDOW_MS, now, member],
                client=self._redis,
            )
            remaining = max(0, rate - int(used)) if allowed else 0
            return Decision(bool(allowed), rate, remaining, int(retry_after), algorithm)

        if algorithm == "fixed_window":
            window_id = now // self.WINDOW_MS
            allowed, used, retry_after = await self._fixed_window(
                keys=[f"{key}:{window_id}"],
                args=[rate, self.WINDOW_MS, now],
                client=self._redis,
            )
            remaining = max(0, rate - int(used)) if allowed else 0
            return Decision(bool(allowed), rate, remaining, int(retry_after), algorithm)

        raise ValueError(f"未知限流算法: {algorithm}")
