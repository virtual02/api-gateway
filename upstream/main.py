"""被测的上游服务（mock）。

提供三类端点：
- /echo   回显请求，用于验证转发语义（方法、路径、body、header 是否原样到达）
- /slow   固定延迟，用于验证网关超时映射为 504
- /flaky  按失败率返回 500，用于驱动熔断
- /stats  返回本进程实际收到的请求数，这是“限流到底有没有拦住流量”的权威口径：
          不看网关日志，直接数后端收到了多少
"""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

from fastapi import FastAPI, Request
from starlette.responses import JSONResponse

app = FastAPI(title="mock-upstream")

STATE: dict[str, Any] = {
    "total": 0,
    "by_path": {},
    "by_method": {},
    "fail_rate": 0.0,
    "started_at": time.time(),
}


def _count(path: str, method: str) -> None:
    STATE["total"] += 1
    STATE["by_path"][path] = STATE["by_path"].get(path, 0) + 1
    STATE["by_method"][method] = STATE["by_method"].get(method, 0) + 1


@app.get("/healthz")
async def healthz() -> JSONResponse:
    return JSONResponse({"status": "ok"})


@app.get("/stats")
async def stats() -> JSONResponse:
    elapsed = max(time.time() - STATE["started_at"], 1e-9)
    return JSONResponse(
        {
            "total": STATE["total"],
            "by_path": STATE["by_path"],
            "by_method": STATE["by_method"],
            "fail_rate": STATE["fail_rate"],
            "qps_avg": round(STATE["total"] / elapsed, 2),
        }
    )


@app.post("/admin/fail_rate")
async def set_fail_rate(request: Request) -> JSONResponse:
    payload = await request.json()
    STATE["fail_rate"] = float(payload.get("rate", 0.0))
    return JSONResponse({"fail_rate": STATE["fail_rate"]})


@app.post("/admin/reset")
async def reset() -> JSONResponse:
    STATE["total"] = 0
    STATE["by_path"] = {}
    STATE["by_method"] = {}
    STATE["fail_rate"] = 0.0
    STATE["started_at"] = time.time()
    return JSONResponse({"reset": True})


async def _echo(request: Request, rest: str = "") -> JSONResponse:
    _count(request.url.path, request.method)
    body = await request.body()
    return JSONResponse(
        {
            "method": request.method,
            "path": request.url.path,
            "query": request.url.query,
            "body": body.decode("utf-8", errors="replace"),
            "headers": {
                k: v
                for k, v in request.headers.items()
                if k.lower() in {"content-type", "x-trace-id", "accept"}
            },
            "received_at": round(time.time(), 3),
        }
    )


async def _slow(request: Request, rest: str = "") -> JSONResponse:
    _count(request.url.path, request.method)
    delay = float(request.query_params.get("delay", "1.0"))
    delay = min(max(delay, 0.0), 10.0)
    await asyncio.sleep(delay)
    return JSONResponse({"slept": delay})


async def _flaky(request: Request, rest: str = "") -> JSONResponse:
    _count(request.url.path, request.method)
    rate = STATE["fail_rate"]
    failed = rate >= 1.0 or (rate > 0 and (os.urandom(1)[0] / 255.0) < rate)
    if failed:
        return JSONResponse({"error": "injected_failure"}, status_code=500)
    return JSONResponse({"ok": True, "fail_rate": rate})


for _method in ("GET", "POST", "PUT", "PATCH", "DELETE"):
    for _base, _handler in (("/echo", _echo), ("/slow", _slow), ("/flaky", _flaky)):
        app.add_api_route(_base, _handler, methods=[_method])
        # 网关会把前缀之后的剩余路径原样拼上来，这里一并接住
        app.add_api_route(_base + "/{rest:path}", _handler, methods=[_method])
