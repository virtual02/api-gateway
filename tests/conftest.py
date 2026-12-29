"""测试夹具：真实 Redis（DB 15 隔离）+ 真实上游进程。

网关自身用 ASGITransport 从公开入口进入，上游走真实 HTTP 回环，
这样“网关拒绝了请求”可以被“上游到底收到多少”独立验证。
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

TEST_REDIS = "redis://127.0.0.1:6379/15"

# 必须在导入应用之前固定环境，保证测试跑在 db15 与固定阈值上
os.environ["GATEWAY_REDIS_URL"] = TEST_REDIS
os.environ["GATEWAY_UPSTREAM"] = "http://127.0.0.1:9501"
os.environ["GATEWAY_API_KEYS"] = "test-key:free,bad-plan:none"
os.environ["GATEWAY_UPSTREAM_TIMEOUT"] = "1.0"
os.environ["GATEWAY_BREAKER_MIN_SAMPLES"] = "5"
os.environ["GATEWAY_BREAKER_FAIL_THRESHOLD"] = "0.5"
os.environ["GATEWAY_BREAKER_COOLDOWN"] = "1.5"
os.environ["GATEWAY_BREAKER_PROBE_TIMEOUT"] = "1.0"
os.environ["GATEWAY_ADMIN_TOKEN"] = "dev-admin"
os.environ["GATEWAY_RATE"] = "100"
os.environ["GATEWAY_BURST"] = "100"
os.environ["GATEWAY_ALGORITHM"] = "token_bucket"
# 观测采样默认 5s，测试里压到 0.2s，否则一个用例要等十几秒才有第二个点
os.environ["GATEWAY_OBS_INTERVAL"] = "0.2"

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
UPSTREAM = "http://127.0.0.1:9501"

import httpx  # noqa: E402
import pytest  # noqa: E402
import redis  # noqa: E402


def _upstream_alive() -> bool:
    try:
        resp = httpx.get(f"{UPSTREAM}/healthz", timeout=1.0)
        return resp.status_code == 200
    except Exception:  # noqa: BLE001
        return False


@pytest.fixture(scope="session", autouse=True)
def upstream_process():
    """复用已在运行的上游，否则拉起一个真实进程。"""
    proc: subprocess.Popen | None = None
    if not _upstream_alive():
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "upstream.main:app", "--port", "9501",
             "--log-level", "warning"],
            cwd=str(ROOT),
        )
        for _ in range(60):
            if _upstream_alive():
                break
            time.sleep(0.25)
        else:
            proc.terminate()
            raise RuntimeError("上游服务未能启动")
    yield
    if proc is not None:
        proc.terminate()
        proc.wait(timeout=10)


@pytest.fixture(autouse=True)
def clean_redis():
    client = redis.Redis.from_url(TEST_REDIS, protocol=2)
    client.flushdb()
    client.close()
    httpx.post(f"{UPSTREAM}/admin/reset", timeout=5.0)
    yield


@pytest.fixture
async def client():
    from app.main import app

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://gw", timeout=15.0
        ) as http_client:
            yield http_client


@pytest.fixture
async def breaker():
    from app.breaker import CircuitBreaker
    from app.redis_client import close_redis, get_redis

    redis_client = get_redis(TEST_REDIS)
    instance = CircuitBreaker(
        redis_client,
        min_samples=5,
        fail_threshold=0.5,
        cooldown_ms=1500,
        probe_timeout_ms=1000,
    )
    yield instance
    await instance.reset("http://127.0.0.1:9001")
    await close_redis()


@pytest.fixture
async def limiter():
    from app.limiter import RateLimiter
    from app.redis_client import close_redis, get_redis

    redis_client = get_redis(TEST_REDIS)
    yield RateLimiter(redis_client)
    await close_redis()


def upstream_total() -> int:
    return httpx.get(f"{UPSTREAM}/stats", timeout=5.0).json()["total"]


def set_fail_rate(rate: float) -> None:
    httpx.post(f"{UPSTREAM}/admin/fail_rate", json={"rate": rate}, timeout=5.0)
