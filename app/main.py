"""网关入口：鉴权 -> 限流 -> 熔断 -> 转发 -> 记指标。

顺序是有意为之：先限流再熔断。限流保护的是网关自身和后端的总入口，
熔断保护的是“已经不可用的上游”。如果把熔断放在限流前面，被熔断挡掉的请求
不消耗令牌，恢复后一瞬间会涌入超过配额的流量。
"""

from __future__ import annotations

import json
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles
from starlette.responses import FileResponse, JSONResponse, Response, StreamingResponse

from app import metrics, observability
from app.auth import Authenticator
from app.breaker import CircuitBreaker
from app.config import ADMIN_TOKEN, LIMIT_CONFIG_KEY, ROUTES, SETTINGS, resolve_route
from app.limiter import RateLimiter
from app.proxy import forward
from app.redis_client import close_redis, get_redis

logging.basicConfig(level=logging.INFO, format="%(message)s")
access_log = logging.getLogger("gateway.access")

STATIC_DIR = Path(__file__).resolve().parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    redis = get_redis(SETTINGS.redis_url)
    await redis.ping()

    app.state.redis = redis
    app.state.limiter = RateLimiter(redis)
    app.state.breaker = CircuitBreaker(
        redis,
        min_samples=SETTINGS.breaker_min_samples,
        fail_threshold=SETTINGS.breaker_fail_threshold,
        cooldown_ms=SETTINGS.breaker_cooldown_ms,
        probe_timeout_ms=SETTINGS.breaker_probe_timeout_ms,
    )
    app.state.auth = Authenticator(redis, SETTINGS.api_keys, enabled=SETTINGS.auth_enabled)
    await app.state.auth.ensure_seeded()
    app.state.http = httpx.AsyncClient(
        limits=httpx.Limits(max_connections=256, max_keepalive_connections=128),
        follow_redirects=False,
    )
    # 观测采样器：只读 Prometheus 累计值并写增量，失败不影响数据面
    app.state.sampler = observability.DeltaSampler(
        redis, SETTINGS.obs_interval_s, SETTINGS.obs_retention_s
    )
    app.state.sampler.start()
    try:
        yield
    finally:
        await app.state.sampler.stop()
        await app.state.http.aclose()
        await close_redis()


app = FastAPI(title="api-gateway", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/healthz")
async def healthz() -> JSONResponse:
    redis_ok = True
    try:
        await app.state.redis.ping()
    except Exception:  # noqa: BLE001
        redis_ok = False
    return JSONResponse({"status": "ok" if redis_ok else "degraded", "redis": redis_ok})


@app.get("/metrics")
async def metrics_endpoint() -> Response:
    body, content_type = metrics.render()
    return Response(content=body, media_type=content_type)


@app.get("/gateway/status")
async def gateway_status() -> JSONResponse:
    upstream = SETTINGS.upstream_base
    snapshot = await app.state.breaker.snapshot(upstream)
    live_limit = await app.state.redis.hgetall(LIMIT_CONFIG_KEY)
    return JSONResponse(
        {
            "upstream": upstream,
            "breaker": snapshot,
            "rate_limit_enabled": SETTINGS.rate_limit_enabled,
            "default_algorithm": SETTINGS.default_algorithm,
            "default_rate": SETTINGS.default_rate,
            "live_limit_override": live_limit or None,
            "breaker_config": {
                "min_samples": SETTINGS.breaker_min_samples,
                "fail_threshold": SETTINGS.breaker_fail_threshold,
                "cooldown_s": SETTINGS.breaker_cooldown_s,
            },
            "routes": [
                {
                    "prefix": r.prefix,
                    "upstream_path": r.upstream_path,
                    "algorithm": r.algorithm or SETTINGS.default_algorithm,
                    "rate": r.rate,
                    "burst": r.burst,
                }
                for r in ROUTES
            ],
        }
    )


def _observer_ok(request: Request) -> bool:
    """观测面与数据面隔离：序列与推送接口只认管理面令牌，业务 Key 拿不到。"""
    token = request.headers.get("x-admin-token") or request.query_params.get("token")
    return token == ADMIN_TOKEN


@app.get("/dashboard")
async def dashboard() -> Response:
    """看板页面本身不含数据，令牌由页面从 URL 读出后随请求带上。"""
    return FileResponse(STATIC_DIR / "dashboard.html")


@app.get("/observability/series")
async def observability_series(request: Request, minutes: int = 0) -> JSONResponse:
    if not _observer_ok(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    window = minutes or SETTINGS.obs_window_minutes
    window = max(1, min(window, max(1, SETTINGS.obs_retention_s // 60)))
    payload = await observability.collect_series(app.state.redis, window)
    payload["breaker"] = await app.state.breaker.snapshot(SETTINGS.upstream_base)
    payload["breaker"]["enabled"] = SETTINGS.breaker_enabled
    payload["breaker"]["cooldown_s"] = SETTINGS.breaker_cooldown_s
    payload["sampler"] = app.state.sampler.status()
    payload["upstream"] = SETTINGS.upstream_base
    payload["default_algorithm"] = SETTINGS.default_algorithm
    return JSONResponse(payload)


@app.get("/observability/stream")
async def observability_stream(request: Request, minutes: int = 0) -> Response:
    if not _observer_ok(request):
        return JSONResponse({"error": "forbidden"}, status_code=403)
    window = minutes or SETTINGS.obs_window_minutes
    window = max(1, min(window, max(1, SETTINGS.obs_retention_s // 60)))
    interval = max(1.0, SETTINGS.obs_interval_s * 2)

    async def frames():
        # 每帧补齐运行态字段，前端不必区分"首帧来自 fetch、后续来自推送"
        async for payload in observability.stream(request, app.state.redis, window, interval):
            payload["breaker"] = await app.state.breaker.snapshot(SETTINGS.upstream_base)
            payload["breaker"]["enabled"] = SETTINGS.breaker_enabled
            payload["breaker"]["cooldown_s"] = SETTINGS.breaker_cooldown_s
            payload["sampler"] = app.state.sampler.status()
            payload["upstream"] = SETTINGS.upstream_base
            payload["default_algorithm"] = SETTINGS.default_algorithm
            yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"

    return StreamingResponse(
        frames(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


async def _effective_limit(route) -> tuple[str, int, int]:
    """运行时配置优先，其次是路由配置，最后是全局默认。"""
    live = await app.state.redis.hgetall(LIMIT_CONFIG_KEY)
    algorithm = live.get("algorithm") or route.algorithm or SETTINGS.default_algorithm
    rate = int(live.get("rate", 0)) or (route.rate if route.rate > 0 else SETTINGS.default_rate)
    burst = int(live.get("burst", 0)) or (
        route.burst if route.burst > 0 else SETTINGS.default_burst
    )
    return algorithm, rate, burst


@app.post("/admin/limit")
async def admin_set_limit(request: Request) -> JSONResponse:
    """改限流参数。数据面调用方拿不到这个令牌，避免自助提额。"""
    if request.headers.get("x-admin-token") != ADMIN_TOKEN:
        return JSONResponse({"error": "forbidden"}, status_code=403)

    payload = await request.json()
    mapping = {
        k: str(payload[k]) for k in ("algorithm", "rate", "burst") if k in payload
    }
    if not mapping:
        return JSONResponse({"error": "nothing_to_update"}, status_code=400)
    if "algorithm" in mapping and mapping["algorithm"] not in (
        "token_bucket",
        "sliding_window",
        "fixed_window",
        "idle",
    ):
        return JSONResponse({"error": "unknown_algorithm"}, status_code=400)

    await app.state.redis.hset(LIMIT_CONFIG_KEY, mapping=mapping)
    return JSONResponse({"applied": mapping})


@app.delete("/admin/limit")
async def admin_clear_limit(request: Request) -> JSONResponse:
    if request.headers.get("x-admin-token") != ADMIN_TOKEN:
        return JSONResponse({"error": "forbidden"}, status_code=403)
    await app.state.redis.delete(LIMIT_CONFIG_KEY)
    return JSONResponse({"cleared": True})


@app.post("/admin/breaker/reset")
async def admin_reset_breaker(request: Request) -> JSONResponse:
    if request.headers.get("x-admin-token") != ADMIN_TOKEN:
        return JSONResponse({"error": "forbidden"}, status_code=403)
    await app.state.breaker.reset(SETTINGS.upstream_base)
    return JSONResponse({"reset": True})


def _limit_headers(decision, algorithm: str) -> dict[str, str]:
    return {
        "X-RateLimit-Limit": str(decision.limit),
        "X-RateLimit-Remaining": str(decision.remaining),
        "X-RateLimit-Algorithm": algorithm,
    }


@app.api_route(
    "/{full_path:path}",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"],
)
async def handle(request: Request, full_path: str) -> Response:
    started = time.perf_counter()
    path = "/" + full_path
    route = resolve_route(path)
    route_name = route.prefix if route is not None else "unmatched"

    if route is None and SETTINGS.strict_routing:
        metrics.record_reject(route_name, "no_route")
        return JSONResponse({"error": "route_not_found", "path": path}, status_code=404)

    # 1) 鉴权
    principal, reason = await app.state.auth.authenticate(request.headers.get("x-api-key"))
    if principal is None:
        metrics.record_reject(route_name, reason)
        metrics.record_request(route_name, "anonymous", 401)
        return JSONResponse({"error": reason}, status_code=401)

    # 2) 限流
    limit_headers: dict[str, str] = {}
    if route is not None and SETTINGS.rate_limit_enabled:
        algorithm, rate, burst = await _effective_limit(route)
        if algorithm != "idle":
            key = f"gw:rl:{algorithm}:{route_name}:{principal.key}"
            decision = await app.state.limiter.acquire(key, rate, burst, algorithm)
            limit_headers = _limit_headers(decision, algorithm)
            metrics.set_remaining(route_name, principal.key, decision.remaining)
            if not decision.allowed:
                metrics.record_reject(route_name, "rate_limited")
                metrics.record_request(route_name, principal.key, 429)
                headers = dict(limit_headers)
                headers["Retry-After"] = str(decision.retry_after_s)
                return JSONResponse(
                    {
                        "error": "rate_limited",
                        "limit": decision.limit,
                        "algorithm": algorithm,
                        "retry_after_ms": decision.retry_after_ms,
                    },
                    status_code=429,
                    headers=headers,
                )

    # 3) 熔断
    upstream_state = "closed"
    if SETTINGS.breaker_enabled:
        breaker_decision = await app.state.breaker.allow(SETTINGS.upstream_base)
        upstream_state = breaker_decision.state
        metrics.set_breaker(SETTINGS.upstream_base, upstream_state == "open")
        if not breaker_decision.allowed:
            metrics.record_reject(route_name, "breaker_open")
            metrics.record_request(route_name, principal.key, 503)
            return JSONResponse(
                {"error": "upstream_circuit_open", "state": upstream_state},
                status_code=503,
                headers={"Retry-After": str(int(SETTINGS.breaker_cooldown_s))},
            )

    # 4) 转发
    if route is None:
        prefix, target = "", path
    else:
        prefix, target = route.prefix, route.upstream_path

    result = await forward(
        request,
        app.state.http,
        SETTINGS.upstream_base,
        prefix,
        target,
        timeout_s=SETTINGS.upstream_timeout_s,
        retry_idempotent=route.retry_idempotent if route else True,
    )

    # 5) 记账：只有 5xx 和无响应算上游失败，4xx 是业务结果，不触发熔断
    if SETTINGS.breaker_enabled:
        ok = result.error == "" and result.upstream_status < 500
        new_state = await app.state.breaker.record(SETTINGS.upstream_base, ok)
        upstream_state = new_state
        metrics.set_breaker(SETTINGS.upstream_base, new_state == "open")

    metrics.record_request(route_name, principal.key, result.response.status_code)
    metrics.record_duration(route_name, (time.perf_counter() - started))

    for key, value in limit_headers.items():
        result.response.headers[key] = value
    result.response.headers["X-Gateway-Route"] = route_name
    result.response.headers["X-Gateway-Breaker"] = upstream_state

    access_log.info(
        json.dumps(
            {
                "ts": round(time.time(), 3),
                "route": route_name,
                "consumer": principal.key,
                "method": request.method,
                "path": path,
                "status": result.response.status_code,
                "upstream_status": result.upstream_status,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                "upstream_ms": round(result.duration_ms, 2),
                "error": result.error,
                "breaker": upstream_state,
                "remaining": limit_headers.get("X-RateLimit-Remaining"),
            },
            ensure_ascii=False,
        )
    )

    return result.response
