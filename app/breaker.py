"""跨实例熔断器。

状态机：closed -> open（失败率达标）-> half_open（冷却结束放行探测）-> closed（探测成功）
每个上游服务一个 key，多个网关实例读写同一份状态，所以 A 实例熔断后 B 实例立即也会拒绝，
不会出现“每个实例各熔断各的、后端仍被轮流打穿”的情况。
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path

from redis.asyncio import Redis

LUA_DIR = Path(__file__).resolve().parent / "lua"

STATE_CLOSED = "closed"
STATE_OPEN = "open"
STATE_HALF_OPEN = "half_open"


@dataclass(slots=True)
class BreakerDecision:
    allowed: bool
    state: str

    @property
    def rejected(self) -> bool:
        return not self.allowed


class CircuitBreaker:
    def __init__(
        self,
        redis: Redis,
        min_samples: int = 20,
        fail_threshold: float = 0.5,
        cooldown_ms: int = 10_000,
        probe_timeout_ms: int = 2_000,
    ) -> None:
        self._redis = redis
        self.min_samples = min_samples
        self.fail_threshold = fail_threshold
        self.cooldown_ms = cooldown_ms
        self.probe_timeout_ms = probe_timeout_ms
        self._allow_script = redis.register_script(
            (LUA_DIR / "breaker_allow.lua").read_text("utf-8")
        )
        self._record_script = redis.register_script(
            (LUA_DIR / "breaker_record.lua").read_text("utf-8")
        )

    @staticmethod
    def key_for(upstream: str) -> str:
        return f"gw:cb:{upstream}"

    async def allow(self, upstream: str) -> BreakerDecision:
        now = int(time.time() * 1000)
        decision, state = await self._allow_script(
            keys=[self.key_for(upstream)],
            args=[now, self.cooldown_ms, self.probe_timeout_ms],
            client=self._redis,
        )
        return BreakerDecision(allowed=(decision == "allow"), state=str(state))

    async def record(self, upstream: str, ok: bool) -> str:
        now = int(time.time() * 1000)
        state = await self._record_script(
            keys=[self.key_for(upstream)],
            args=[1 if ok else 0, now, self.min_samples, self.fail_threshold, self.cooldown_ms],
            client=self._redis,
        )
        return str(state)

    async def snapshot(self, upstream: str) -> dict:
        raw = await self._redis.hgetall(self.key_for(upstream))
        return {
            "state": raw.get("state", STATE_CLOSED),
            "opened_at": int(raw.get("opened_at", 0) or 0),
            "failures": int(raw.get("failures", 0) or 0),
            "total": int(raw.get("total", 0) or 0),
        }

    async def reset(self, upstream: str) -> None:
        await self._redis.delete(self.key_for(upstream))
