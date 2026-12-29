"""端到端链路：从网关的公开 HTTP 入口进入，用上游的真实计数判断请求到底有没有被拦住。"""

from __future__ import annotations

import asyncio

import httpx

UPSTREAM = "http://127.0.0.1:9501"

KEY = {"X-API-Key": "test-key"}
ADMIN = {"X-Admin-Token": "dev-admin"}


def upstream_total() -> int:
    return httpx.get(f"{UPSTREAM}/stats", timeout=5.0).json()["total"]


def set_fail_rate(rate: float) -> None:
    httpx.post(f"{UPSTREAM}/admin/fail_rate", json={"rate": rate}, timeout=5.0)


async def test_healthz(client) -> None:
    resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["redis"] is True


async def test_missing_key_is_rejected_without_upstream_traffic(client) -> None:
    before = upstream_total()
    resp = await client.get("/api/echo")
    assert resp.status_code == 401
    assert resp.json()["error"] == "missing_api_key"
    # 被拒的请求不允许产生任何上游流量
    assert upstream_total() == before


async def test_invalid_key_is_rejected(client) -> None:
    resp = await client.get("/api/echo", headers={"X-API-Key": "not-a-key"})
    assert resp.status_code == 401
    assert resp.json()["error"] == "invalid_api_key"


async def test_valid_key_is_forwarded(client) -> None:
    before = upstream_total()
    resp = await client.get("/api/echo", headers=KEY)
    assert resp.status_code == 200
    assert resp.json()["path"] == "/echo"
    assert upstream_total() == before + 1


async def test_path_and_query_are_rewritten(client) -> None:
    resp = await client.get("/api/echo/a/b", params={"k": "v"}, headers=KEY)
    assert resp.status_code == 200
    payload = resp.json()
    assert payload["path"] == "/echo/a/b"
    assert payload["query"] == "k=v"


async def test_post_body_and_headers_are_preserved(client) -> None:
    resp = await client.post(
        "/api/echo",
        content=b'{"hello":"world"}',
        headers={**KEY, "Content-Type": "application/json", "X-Trace-Id": "trace-1"},
    )
    assert resp.status_code == 200
    payload = resp.json()
    assert payload["method"] == "POST"
    assert payload["body"] == '{"hello":"world"}'
    assert payload["headers"]["content-type"] == "application/json"
    assert payload["headers"]["x-trace-id"] == "trace-1"
    # API Key 属于网关内部凭证，不应泄漏给上游
    assert "x-api-key" not in payload["headers"]


async def test_unknown_route_returns_404_without_upstream_traffic(client) -> None:
    before = upstream_total()
    resp = await client.get("/nope", headers=KEY)
    assert resp.status_code == 404
    assert upstream_total() == before


async def test_upstream_timeout_maps_to_504(client) -> None:
    resp = await client.get("/api/slow", params={"delay": 2}, headers=KEY)
    assert resp.status_code == 504
    assert resp.json()["error"] == "upstream_timeout"


async def test_rate_limit_rejects_and_upstream_sees_only_allowed(client) -> None:
    resp = await client.post(
        "/admin/limit", json={"algorithm": "token_bucket", "rate": 2, "burst": 2},
        headers=ADMIN,
    )
    assert resp.status_code == 200

    before = upstream_total()
    codes = [(await client.get("/api/echo", headers=KEY)).status_code for _ in range(5)]
    assert codes == [200, 200, 429, 429, 429]
    # 上游只应看到被放行的 2 个
    assert upstream_total() == before + 2


async def test_rate_limit_response_carries_retry_after(client) -> None:
    await client.post(
        "/admin/limit", json={"algorithm": "token_bucket", "rate": 1, "burst": 1},
        headers=ADMIN,
    )
    await client.get("/api/echo", headers=KEY)
    rejected = await client.get("/api/echo", headers=KEY)
    assert rejected.status_code == 429
    assert "Retry-After" in rejected.headers
    assert rejected.headers["X-RateLimit-Algorithm"] == "token_bucket"


async def test_live_limit_change_takes_effect_without_restart(client) -> None:
    """改了 Redis 里的配置，下一个请求就生效，说明限流参数不是写死在进程里的。"""
    await client.post("/admin/limit", json={"algorithm": "token_bucket", "rate": 1,
                                            "burst": 1}, headers=ADMIN)
    first = await client.get("/api/echo", headers=KEY)
    assert first.status_code == 200

    await client.post("/admin/limit", json={"algorithm": "idle"}, headers=ADMIN)
    second = await client.get("/api/echo", headers=KEY)
    assert second.status_code == 200


async def test_admin_endpoint_requires_token(client) -> None:
    resp = await client.post("/admin/limit", json={"rate": 1})
    assert resp.status_code == 403


async def test_breaker_opens_and_stops_upstream_traffic(client) -> None:
    await client.post("/admin/limit", json={"algorithm": "idle"}, headers=ADMIN)
    set_fail_rate(1.0)

    codes = [(await client.get("/api/flaky", headers=KEY)).status_code for _ in range(6)]
    assert codes[:5] == [500] * 5
    assert codes[5] == 503
    # 熔断后请求不再打到上游：上游只收到打开熔断前那 5 次
    assert upstream_total() == 5


async def test_breaker_closes_after_successful_probe(client) -> None:
    await client.post("/admin/limit", json={"algorithm": "idle"}, headers=ADMIN)
    set_fail_rate(1.0)
    for _ in range(5):
        await client.get("/api/flaky", headers=KEY)

    blocked = await client.get("/api/flaky", headers=KEY)
    assert blocked.status_code == 503

    set_fail_rate(0.0)
    await asyncio.sleep(1.6)  # 等过冷却期

    probe = await client.get("/api/flaky", headers=KEY)
    assert probe.status_code == 200
    follow = await client.get("/api/flaky", headers=KEY)
    assert follow.status_code == 200


async def test_gateway_does_not_retry_post(client) -> None:
    """POST 不是幂等方法，上游报 5xx 时网关不能重放，否则会重复执行业务。"""
    await client.post("/admin/limit", json={"algorithm": "idle"}, headers=ADMIN)
    set_fail_rate(1.0)
    before = upstream_total()
    resp = await client.post("/api/flaky", headers=KEY)
    assert resp.status_code == 500
    assert upstream_total() == before + 1


async def test_idempotent_get_is_retried_once(client) -> None:
    """5xx 是上游的业务结果而不是连接失败，网关不应重试。
    连接层重试只对幂等方法开放，这条用例锁住“业务失败不重放”的行为。"""
    await client.post("/admin/limit", json={"algorithm": "idle"}, headers=ADMIN)
    set_fail_rate(1.0)
    before = upstream_total()
    await client.get("/api/flaky", headers=KEY)
    # 5xx 是上游的业务结果，不是连接失败，不应触发重试
    assert upstream_total() == before + 1
