"""三种限流算法的行为边界。

这些用例直接用固定时间戳驱动，不依赖真实时钟，所以“窗口边界”这类时序敏感行为
可以被稳定复现，而不是靠 sleep 碰运气。
"""

from __future__ import annotations

import asyncio

BASE = 1_700_000_000_000  # 固定基准时间，窗口编号可预测


async def test_token_bucket_allows_burst_then_rejects(limiter) -> None:
    results = [
        await limiter.acquire(f"tb:burst", rate=10, burst=5, algorithm="token_bucket",
                              now_ms=BASE)
        for _ in range(7)
    ]
    allowed = [r.allowed for r in results]
    assert allowed == [True] * 5 + [False] * 2
    assert results[-1].retry_after_ms > 0


async def test_token_bucket_refills_by_rate(limiter) -> None:
    # 桶容量 1，同一毫秒内第二次必被拒
    first = await limiter.acquire("tb:refill", rate=100, burst=1,
                                  algorithm="token_bucket", now_ms=BASE)
    second = await limiter.acquire("tb:refill", rate=100, burst=1,
                                   algorithm="token_bucket", now_ms=BASE)
    assert first.allowed is True
    assert second.allowed is False

    # 过了 10ms，按 100/s 补充约 1 个令牌
    third = await limiter.acquire("tb:refill", rate=100, burst=1,
                                  algorithm="token_bucket", now_ms=BASE + 10)
    assert third.allowed is True


async def test_token_bucket_never_exceeds_capacity(limiter) -> None:
    """长时间空闲后补充的令牌不能超过桶容量。"""
    await limiter.acquire("tb:overfill", rate=10, burst=3, algorithm="token_bucket",
                          now_ms=BASE)
    # 空闲 10 秒，理论补充 100 个，但容量只有 3：打 4 个只能过 3 个
    results = [
        await limiter.acquire("tb:overfill", rate=10, burst=3, algorithm="token_bucket",
                              now_ms=BASE + 10_000)
        for _ in range(4)
    ]
    assert sum(1 for r in results if r.allowed) == 3


async def test_sliding_window_blocks_at_limit(limiter) -> None:
    results = [
        await limiter.acquire("sw:limit", rate=3, burst=3, algorithm="sliding_window",
                              now_ms=BASE + i)
        for i in range(4)
    ]
    assert [r.allowed for r in results] == [True, True, True, False]


async def test_sliding_window_recovers_after_window(limiter) -> None:
    for i in range(3):
        await limiter.acquire("sw:recover", rate=3, burst=3, algorithm="sliding_window",
                              now_ms=BASE + i)
    blocked = await limiter.acquire("sw:recover", rate=3, burst=3,
                                    algorithm="sliding_window", now_ms=BASE + 10)
    assert blocked.allowed is False
    # 越过 1 秒窗口后应当恢复
    later = await limiter.acquire("sw:recover", rate=3, burst=3,
                                  algorithm="sliding_window", now_ms=BASE + 1_200)
    assert later.allowed is True


async def test_fixed_window_double_burst_at_boundary(limiter) -> None:
    """固定窗口的已知缺陷：窗口切换处可放行接近两倍配额。

    这条不是“测出来的 bug”，而是有意保留的对照组，用来说明为什么生产要选令牌桶。
    """
    window = limiter.WINDOW_MS
    # 落在同一个窗口的末尾
    tail = BASE - (BASE % window) + window - 1
    head = tail + 1  # 下一窗口的第一个毫秒

    tail_results = [
        await limiter.acquire("fw:boundary", rate=3, burst=3, algorithm="fixed_window",
                              now_ms=tail)
        for _ in range(3)
    ]
    head_results = [
        await limiter.acquire("fw:boundary", rate=3, burst=3, algorithm="fixed_window",
                              now_ms=head)
        for _ in range(3)
    ]
    assert all(r.allowed for r in tail_results)
    assert all(r.allowed for r in head_results)
    # 两个相邻窗口合计放行了 6 个，是配额的两倍
    assert len(tail_results) + len(head_results) == 6


async def test_same_window_does_not_double_burst(limiter) -> None:
    """同一窗口内仍然严格，证明上面的双倍来自“跨窗口”而不是压根没限住。"""
    window = limiter.WINDOW_MS
    inside = BASE - (BASE % window) + 10
    results = [
        await limiter.acquire("fw:inside", rate=3, burst=3, algorithm="fixed_window",
                              now_ms=inside + i)
        for i in range(5)
    ]
    assert sum(1 for r in results if r.allowed) == 3


async def test_lua_limiter_is_exact_under_concurrency(limiter) -> None:
    """60 个并发抢 10 个配额，通过数必须恰好是 10。"""
    decisions = await asyncio.gather(
        *(
            limiter.acquire("tb:race", rate=100, burst=10, algorithm="token_bucket",
                            now_ms=BASE, cost=1)
            for _ in range(60)
        )
    )
    passed = sum(1 for d in decisions if d.allowed)
    assert passed == 10


async def test_naive_limiter_overshoots_under_concurrency(limiter) -> None:
    """对照组：非原子的“先读后写”实现会显著超发。

    这条用例存在的意义是证明上一条通过数恰好为 10 不是“碰巧限住了”，
    而是 Lua 原子性带来的差异。
    """

    async def naive_acquire(key: str, limit: int) -> bool:
        current = int(await limiter._redis.get(key) or 0)
        if current >= limit:
            return False
        await asyncio.sleep(0)  # 放大读与写之间的窗口
        await limiter._redis.set(key, current + 1)
        return True

    await limiter._redis.delete("naive:race")
    results = await asyncio.gather(*(naive_acquire("naive:race", 10) for _ in range(60)))
    passed = sum(1 for r in results if r)
    assert passed > 10, f"预期对照组超发，实际只有 {passed} 个通过"


async def test_limits_are_isolated_per_key(limiter) -> None:
    """不同调用方、不同路由之间配额互不影响。"""
    a1 = await limiter.acquire("iso:a", rate=10, burst=1, algorithm="token_bucket",
                               now_ms=BASE)
    a2 = await limiter.acquire("iso:a", rate=10, burst=1, algorithm="token_bucket",
                               now_ms=BASE)
    b1 = await limiter.acquire("iso:b", rate=10, burst=1, algorithm="token_bucket",
                               now_ms=BASE)
    assert a1.allowed is True
    assert a2.allowed is False
    assert b1.allowed is True
