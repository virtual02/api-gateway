"""熔断状态机：closed -> open -> half_open -> closed，状态存在 Redis 里，跳实例共享。"""

from __future__ import annotations

import asyncio
import time

UPSTREAM = "http://127.0.0.1:9001"


async def test_stays_closed_below_min_samples(breaker) -> None:
    for _ in range(4):
        await breaker.record(UPSTREAM, ok=False)
    snapshot = await breaker.snapshot(UPSTREAM)
    assert snapshot["state"] == "closed"
    assert snapshot["failures"] == 4


async def test_opens_when_failure_rate_reaches_threshold(breaker) -> None:
    for _ in range(5):
        await breaker.record(UPSTREAM, ok=False)
    snapshot = await breaker.snapshot(UPSTREAM)
    assert snapshot["state"] == "open"

    decision = await breaker.allow(UPSTREAM)
    assert decision.allowed is False
    assert decision.state == "open"


async def test_rejects_while_open_before_cooldown(breaker) -> None:
    for _ in range(5):
        await breaker.record(UPSTREAM, ok=False)
    decision = await breaker.allow(UPSTREAM)
    assert decision.rejected is True


async def test_half_open_after_cooldown(breaker) -> None:
    for _ in range(5):
        await breaker.record(UPSTREAM, ok=False)
    # 手工把开启时间往前拨，等价于等过了冷却期
    await breaker._redis.hset(breaker.key_for(UPSTREAM), "opened_at",
                              str(int(time.time() * 1000) - 5000))
    decision = await breaker.allow(UPSTREAM)
    assert decision.allowed is True
    assert decision.state == "half_open"
    assert (await breaker.snapshot(UPSTREAM))["state"] == "half_open"


async def test_probe_success_closes_breaker(breaker) -> None:
    for _ in range(5):
        await breaker.record(UPSTREAM, ok=False)
    await breaker._redis.hset(breaker.key_for(UPSTREAM), "opened_at",
                              str(int(time.time() * 1000) - 5000))
    await breaker.allow(UPSTREAM)  # 触发 half_open
    state = await breaker.record(UPSTREAM, ok=True)
    assert state == "closed"
    snapshot = await breaker.snapshot(UPSTREAM)
    assert snapshot["state"] == "closed"
    assert snapshot["failures"] == 0


async def test_probe_failure_reopens(breaker) -> None:
    for _ in range(5):
        await breaker.record(UPSTREAM, ok=False)
    await breaker._redis.hset(breaker.key_for(UPSTREAM), "opened_at",
                              str(int(time.time() * 1000) - 5000))
    await breaker.allow(UPSTREAM)  # half_open
    state = await breaker.record(UPSTREAM, ok=False)
    assert state == "open"
    decision = await breaker.allow(UPSTREAM)
    assert decision.rejected is True


async def test_probe_lease_timeout_reopens(breaker) -> None:
    """探测请求既没成功也没失败（进程挂了），租约过期后应重新熔断，
    不能让上游一直处于半开状态被试探。"""
    for _ in range(5):
        await breaker.record(UPSTREAM, ok=False)
    await breaker._redis.hset(breaker.key_for(UPSTREAM), "opened_at",
                              str(int(time.time() * 1000) - 5000))
    await breaker.allow(UPSTREAM)  # 进入 half_open，探测窗口 1s
    await breaker._redis.hset(breaker.key_for(UPSTREAM), "probe_until",
                              str(int(time.time() * 1000) - 10))  # 模拟探测超时
    decision = await breaker.allow(UPSTREAM)
    assert decision.rejected is True
    assert (await breaker.snapshot(UPSTREAM))["state"] == "open"


async def test_concurrent_records_only_open_once(breaker) -> None:
    """并发上报不能把状态机推成不一致（比如既 open 又保留 half_open 标记）。"""
    await asyncio.gather(*(breaker.record(UPSTREAM, ok=False) for _ in range(20)))
    snapshot = await breaker.snapshot(UPSTREAM)
    assert snapshot["state"] == "open"
    assert snapshot["total"] == 0  # 触发熔断时计数已归零，不会继续累加
