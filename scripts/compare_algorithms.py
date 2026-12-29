"""三种限流算法的受控对照实验。

不用 sleep、不用真实时钟：每个请求带一个明确的时间戳，所以“窗口边界”这种
毫秒级时序可以被稳定复现。跑出来的是确定性的数字，不是“大概测了一下”。

    uv run python scripts/compare_algorithms.py
"""

from __future__ import annotations

import asyncio
import os
import sys

import redis.asyncio as aioredis

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.limiter import RateLimiter  # noqa: E402

RATE = 100
BURST = 100
REDIS_URL = os.environ.get("GATEWAY_REDIS_URL", "redis://127.0.0.1:6379/15")

# 取一个整秒作为窗口起点，固定窗口的编号才可预测
WINDOW_START = 1_700_000_000_000
WINDOW_START -= WINDOW_START % 1000


async def burst_pair(limiter: RateLimiter, algorithm: str, key: str) -> tuple[int, int]:
    """在窗口末尾打一波，紧接着在下一窗口开头再打一波，各 RATE 个。"""
    tail_start = WINDOW_START + 900          # 第一个窗口的第 900ms
    head_start = WINDOW_START + 1000         # 第二个窗口的第 0ms

    async def fire(base: int) -> int:
        decisions = []
        for i in range(RATE):
            decisions.append(
                await limiter.acquire(
                    key, rate=RATE, burst=BURST, algorithm=algorithm,
                    now_ms=base + i,
                )
            )
        return sum(1 for d in decisions if d.allowed)

    first = await fire(tail_start)
    second = await fire(head_start)
    return first, second


async def steady_rate(limiter: RateLimiter, algorithm: str, key: str) -> int:
    """按每秒 RATE 个、持续 3 秒匀速打，观察是否有算法提前把请求拒掉。"""
    passed = 0
    for second in range(3):
        for i in range(RATE):
            decision = await limiter.acquire(
                key, rate=RATE, burst=BURST, algorithm=algorithm,
                now_ms=WINDOW_START + 3000 + second * 1000 + i,
            )
            if decision.allowed:
                passed += 1
    return passed


async def main() -> None:
    client = aioredis.from_url(REDIS_URL, decode_responses=True, protocol=2)
    await client.flushdb()
    limiter = RateLimiter(client)

    print(f"配额：每秒 {RATE} 个，桶容量 {BURST}")
    print()
    print("场景一：窗口边界两波突发（每波 100 个，跨窗口）")
    print(f"{'算法':<16}{'第一波放行':<12}{'第二波放行':<12}{'合计':<8}{'相当于配额'}")
    rows = []
    for algorithm in ("fixed_window", "token_bucket", "sliding_window"):
        first, second = await burst_pair(limiter, algorithm, f"cmp:burst:{algorithm}")
        total = first + second
        rows.append((algorithm, first, second, total))
        print(f"{algorithm:<16}{first:<14}{second:<14}{total:<10}{total / RATE:.2f} 倍")

    print()
    print("场景二：匀速 100/秒持续 3 秒（验证不会误伤正常流量）")
    print(f"{'算法':<16}{'放行数':<10}{'理论值':<10}{'偏差'}")
    for algorithm in ("fixed_window", "token_bucket", "sliding_window"):
        passed = await steady_rate(limiter, algorithm, f"cmp:steady:{algorithm}")
        print(f"{algorithm:<16}{passed:<12}{3 * RATE:<12}{passed - 3 * RATE:+d}")

    await client.flushdb()
    await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
