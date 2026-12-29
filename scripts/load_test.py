"""端到端压测：不看网关日志，直接数上游实际收到多少请求。

多进程压测的原因：单进程 asyncio 客户端在本机只能打出约 120 req/s，
不足以撑满 100 QPS 的配额，多进程才压得出可信的对照。

    uv run python scripts/load_test.py
"""

from __future__ import annotations

import asyncio
import os
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import httpx

GATEWAY = os.environ.get("GATEWAY_URL", "http://127.0.0.1:9500")
UPSTREAM = os.environ.get("UPSTREAM_URL", "http://127.0.0.1:9501")
API_KEY = "demo-key-001"
ADMIN_TOKEN = "dev-admin"


def _warm(_: int) -> int:
    """子进程预热：把 import 与事件循环创建的开销挪到计时窗口之外。"""
    return 0


def _hit(args: tuple[str, int, int, dict[str, str]]) -> dict[int, int]:
    url, n, concurrency, headers = args

    async def main() -> dict[int, int]:
        codes: Counter[int] = Counter()
        sem = asyncio.Semaphore(concurrency)
        async with httpx.AsyncClient(timeout=30.0) as client:

            async def one(i: int) -> None:
                async with sem:
                    for attempt in range(2):
                        try:
                            resp = await client.get(url, params={"i": i}, headers=headers)
                            codes[resp.status_code] += 1
                            return
                        except httpx.HTTPError:
                            # 回环连接在高压下可能被重置，重连一次再放弃
                            if attempt == 1:
                                codes[-1] += 1

            await asyncio.gather(*(one(i) for i in range(n)))
        return dict(codes)

    return asyncio.run(main())


def blast(url: str, total: int, procs: int, concurrency: int) -> tuple[float, Counter]:
    per = total // procs
    codes: Counter[int] = Counter()
    with ProcessPoolExecutor(max_workers=procs) as pool:
        # 一次性并行提交预热任务，强制每个 worker 进程都完成 import 与 loop 创建，
        # 否则这部分开销会混进后续的计时里
        warm = [pool.submit(_warm, i) for i in range(procs)]
        for future in warm:
            future.result()
        started = time.perf_counter()
        for part in pool.map(_hit, [(url, per, concurrency, {"X-API-Key": API_KEY})] * procs):
            codes.update(part)
        elapsed = time.perf_counter() - started
    return elapsed, codes


def upstream_total() -> int:
    return httpx.get(f"{UPSTREAM}/stats", timeout=10.0).json()["total"]


def reset_upstream() -> None:
    httpx.post(f"{UPSTREAM}/admin/reset", timeout=10.0)


def set_limit(**payload) -> None:
    resp = httpx.post(
        f"{GATEWAY}/admin/limit",
        json=payload,
        headers={"X-Admin-Token": ADMIN_TOKEN},
        timeout=10.0,
    )
    resp.raise_for_status()


def set_fail_rate(rate: float) -> None:
    httpx.post(f"{UPSTREAM}/admin/fail_rate", json={"rate": rate}, timeout=10.0)


def reset_breaker() -> None:
    httpx.post(
        f"{GATEWAY}/admin/breaker/reset",
        headers={"X-Admin-Token": ADMIN_TOKEN},
        timeout=10.0,
    )


def report(label: str, elapsed: float, codes: Counter, seen: int) -> None:
    passed = codes.get(200, 0)
    client_errors = codes.get(-1, 0)
    print(
        f"  {label:<24} 耗时 {elapsed:5.2f}s  上游收到 {seen:4d}  "
        f"放行 {passed:4d}  限流 {codes.get(429, 0):4d}  "
        f"熔断 {codes.get(503, 0):4d}  上游5xx {codes.get(500, 0):4d}  "
        f"连接失败 {client_errors:3d}"
    )


def main() -> None:
    total = 300
    rate = 10
    burst = 10

    print(f"单场景请求数 {total}，8 进程 × 15 并发，限流配额 {rate}/s")
    print("（配额按本机回环实测吞吐设定：经网关转发单进程约 31 req/s，")
    print("  取 10 QPS 才能让客户端明显超过配额，对照才有意义）")
    print()

    reset_upstream()
    reset_breaker()
    set_limit(algorithm="idle")
    before = upstream_total()
    elapsed, codes = blast(f"{GATEWAY}/raw/x", total, 8, 15)
    report("无限流（对照）", elapsed, codes, upstream_total() - before)

    for algorithm in ("token_bucket", "fixed_window", "sliding_window"):
        reset_upstream()
        reset_breaker()
        set_limit(algorithm=algorithm, rate=rate, burst=burst)
        before = upstream_total()
        elapsed, codes = blast(f"{GATEWAY}/api/echo", total, 8, 15)
        report(f"{algorithm} {rate}/s", elapsed, codes, upstream_total() - before)

    print()
    print("熔断场景：上游 100% 失败，观察网关是否拦住后续流量")
    reset_upstream()
    reset_breaker()
    set_limit(algorithm="idle")
    set_fail_rate(1.0)
    before = upstream_total()
    elapsed, codes = blast(f"{GATEWAY}/api/flaky", total, 8, 15)
    report("上游全失败", elapsed, codes, upstream_total() - before)
    set_fail_rate(0.0)
    set_limit(algorithm="token_bucket", rate=100, burst=100)
    reset_breaker()


if __name__ == "__main__":
    main()
