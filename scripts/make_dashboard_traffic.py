"""给看板造一段真实流量：正常转发、限流拒绝、上游失败三类同时出现。

用法（网关与上游都已在跑）：
    uv run python scripts/make_dashboard_traffic.py --duration 180

它不伪造任何指标，只是按不同节奏向三条路由发请求，让采样器自己去分桶。
"""

from __future__ import annotations

import argparse
import asyncio
import time
from collections import Counter

import httpx

RETRYABLE = (httpx.ReadError, httpx.ConnectError, httpx.RemoteProtocolError)


async def _get(client: httpx.AsyncClient, path: str, headers: dict, codes: Counter) -> None:
    """单次请求，回环高压下连接可能被重置，只重试一次，仍失败单独计数。"""
    for attempt in range(2):
        try:
            resp = await client.get(path, headers=headers)
            codes[str(resp.status_code)] += 1
            return
        except RETRYABLE:
            if attempt == 1:
                codes["conn_error"] += 1


async def _burst(client: httpx.AsyncClient, headers: dict, codes: Counter, size: int) -> None:
    await asyncio.gather(*[_get(client, "/api/echo", headers, codes) for _ in range(size)])


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://127.0.0.1:9500")
    parser.add_argument("--upstream", default="http://127.0.0.1:9501")
    parser.add_argument("--admin", default="dev-admin")
    parser.add_argument("--key", default="demo-key-001")
    parser.add_argument("--duration", type=float, default=180.0)
    parser.add_argument("--burst", type=int, default=60)
    # 客户端经回环到网关的实际上限只有 31 req/s 左右，用默认 100/s 配额根本压不穿，
    # 所以演示时先把配额压到 8/s，让 2xx 基线和 429 拒绝同时出现在图里。
    parser.add_argument("--limit-rate", type=int, default=8)
    parser.add_argument("--limit-burst", type=int, default=8)
    args = parser.parse_args()

    headers = {"x-api-key": args.key}
    codes: Counter = Counter()
    admin = {"x-admin-token": args.admin}

    async with httpx.AsyncClient(timeout=15.0, base_url=args.base,
                                 limits=httpx.Limits(max_connections=64)) as client:
        await client.post(
            "/admin/limit",
            json={"algorithm": "token_bucket", "rate": args.limit_rate, "burst": args.limit_burst},
            headers=admin,
        )
        async with httpx.AsyncClient(timeout=5.0) as upstream:
            await upstream.post(f"{args.upstream}/admin/fail_rate", json={"rate": 0.25})

        started = time.perf_counter()
        tick = 0
        while time.perf_counter() - started < args.duration:
            tick += 1

            # 不限流路由：稳定的 2xx 基线
            await _get(client, "/raw/echo", headers, codes)

            # 每 20 秒来一波超过桶容量的突发：令牌桶会放掉一部分、拒掉一部分
            if tick % 60 == 0:
                await _burst(client, headers, codes, args.burst)

            # 上游 25% 失败：制造 5xx 与更长的延迟；顺带每 90 拍清一次熔断
            if tick % 18 == 0:
                await _get(client, "/api/flaky", headers, codes)
            if tick % 270 == 0:
                await client.post("/admin/breaker/reset", headers=admin)

            await asyncio.sleep(0.33)

        # 收尾：清掉运行时配额覆盖，让网关回到路由表定义的默认值
        await client.delete("/admin/limit", headers=admin)
        async with httpx.AsyncClient(timeout=5.0) as upstream:
            await upstream.post(f"{args.upstream}/admin/fail_rate", json={"rate": 0.0})

    elapsed = round(time.perf_counter() - started, 1)
    total = sum(v for k, v in codes.items() if k.isdigit())
    print(f"duration={elapsed}s total={total} codes={dict(sorted(codes.items()))}")


if __name__ == "__main__":
    asyncio.run(main())
