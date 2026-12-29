"""观测面：累计指标差分成分钟增量，序列接口与 SSE 从这里读回。

这些用例都从公开入口（ASGI 应用 + 真实 Redis db15）进入，不直接调采样器内部，
因为要证明的是"请求经过网关后，看板能读到它"。
"""

from __future__ import annotations

import asyncio
import json

import pytest

from tests.conftest import TEST_REDIS

pytestmark = pytest.mark.asyncio

ADMIN = {"x-admin-token": "dev-admin"}
KEY = {"x-api-key": "test-key"}


async def _wait_for_sample(seconds: float = 0.9) -> None:
    # 采样周期在 conftest 里压到 0.2s，等 0.9s 足够落两三个桶
    await asyncio.sleep(seconds)


async def test_series_counts_requests_from_public_entry(client):
    for _ in range(6):
        resp = await client.get("/raw/echo", headers=KEY)
        assert resp.status_code == 200

    await _wait_for_sample()
    resp = await client.get("/observability/series", headers=ADMIN)
    assert resp.status_code == 200
    payload = resp.json()

    assert payload["window_minutes"] == 15
    assert len(payload["points"]) == 15
    total = sum(point["total"] for point in payload["points"])
    assert total >= 6, payload
    # 上界是防呆：_created 样本被误当成累计量时窗口会涨到十亿量级，
    # 只断言下界的话这种错误能一路绿灯通过。
    assert total < 1000, payload
    assert any(item["route"] == "/raw" for item in payload["routes"])
    assert payload["sampler"]["interval_s"] == 0.2


async def test_series_reports_rate_limit_rejections(client):
    applied = await client.post(
        "/admin/limit",
        json={"algorithm": "fixed_window", "rate": 1, "burst": 1},
        headers=ADMIN,
    )
    assert applied.status_code == 200

    codes = []
    for _ in range(5):
        resp = await client.get("/api/echo", headers=KEY)
        codes.append(resp.status_code)
    assert 429 in codes, codes

    await _wait_for_sample()
    payload = (await client.get("/observability/series", headers=ADMIN)).json()
    reasons = {item["reason"]: item["count"] for item in payload["reject_reasons"]}
    assert reasons.get("rate_limited", 0) >= 1
    total_rejects = sum(point["rejects"] for point in payload["points"])
    assert total_rejects >= 1


async def test_latency_percentile_is_derived_from_histogram_delta(client):
    for _ in range(4):
        await client.get("/raw/echo", headers=KEY)

    await _wait_for_sample()
    payload = (await client.get("/observability/series", headers=ADMIN)).json()
    sampled = [p for p in payload["points"] if p["samples"] > 0]
    assert sampled, payload
    assert sampled[-1]["p95_ms"] is not None
    assert sampled[-1]["avg_ms"] is not None


async def test_observability_requires_admin_token(client):
    assert (await client.get("/observability/series")).status_code == 403
    assert (await client.get("/observability/series?token=wrong")).status_code == 403
    assert (await client.get("/observability/series?token=dev-admin")).status_code == 200
    assert (await client.get("/observability/stream")).status_code == 403


async def test_dashboard_page_and_vendor_bundle(client):
    page = await client.get("/dashboard")
    assert page.status_code == 200
    assert "观测看板" in page.text
    assert "/static/vendor/echarts.min.js" in page.text

    bundle = await client.get("/static/vendor/echarts.min.js")
    assert bundle.status_code == 200
    assert len(bundle.content) > 500_000


class _FakeRequest:
    """SSE 生成器只用到 is_disconnected，测试里给一个恒为 False 的替身。"""

    async def is_disconnected(self) -> bool:
        return False


async def test_stream_generator_yields_snapshot():
    from app.observability import stream
    from app.redis_client import close_redis, get_redis

    redis_client = get_redis(TEST_REDIS)
    generator = stream(_FakeRequest(), redis_client, 5, 0.05)
    try:
        payload = await generator.__anext__()
    finally:
        await generator.aclose()
        await close_redis()

    # 生成器产出的是快照本身，SSE 帧的拼装与运行态字段由路由补
    assert isinstance(payload, dict)
    assert len(payload["points"]) == 5
    assert payload["generated_at"] > 0
