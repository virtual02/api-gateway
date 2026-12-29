"""转发：把通过鉴权与限流的请求原样送到上游，并把响应透传回调用方。

三个容易踩的坑在这里显式处理：
1. hop-by-hop 头不能透传（connection / transfer-encoding / content-length 等），
   否则 httpx 解压后的正文长度与原头不一致，客户端会挂住或截断。
2. POST 不重试。连接层重试只对幂等方法开放，避免上游其实已经收下请求却被重复执行。
3. 上游超时与上游不可达要区分，分别映射到 504 和 502，调用方才能判断要不要重试。
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import httpx
from starlette.requests import Request
from starlette.responses import Response

HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "x-api-key",
    "content-encoding",
}

IDEMPOTENT_METHODS = {"GET", "HEAD", "OPTIONS", "PUT", "DELETE"}


@dataclass(slots=True)
class ForwardResult:
    response: Response
    upstream_status: int
    duration_ms: float
    error: str  # "" | "timeout" | "connect_error" | "upstream_error"


def _filter_headers(headers: dict[str, str]) -> dict[str, str]:
    return {k: v for k, v in headers.items() if k.lower() not in HOP_BY_HOP}


async def forward(
    request: Request,
    client: httpx.AsyncClient,
    upstream_base: str,
    prefix: str,
    target_path: str,
    timeout_s: float,
    retry_idempotent: bool = True,
) -> ForwardResult:
    """按路由把请求转发到上游。返回 ForwardResult，由调用方负责记指标与熔断。"""
    started = time.perf_counter()

    remainder = request.url.path[len(prefix):]
    url = upstream_base.rstrip("/") + target_path + remainder
    if request.url.query:
        url = f"{url}?{request.url.query}"

    headers = _filter_headers(dict(request.headers))
    body = await request.body()

    attempts = 1 + (1 if retry_idempotent and request.method in IDEMPOTENT_METHODS else 0)

    def _failed(status: int, code: str, err: str) -> ForwardResult:
        return ForwardResult(
            response=Response(
                content='{"error":"' + code + '"}',
                status_code=status,
                media_type="application/json",
            ),
            upstream_status=status,
            duration_ms=(time.perf_counter() - started) * 1000,
            error=err,
        )

    last_error = ""
    for attempt in range(attempts):
        try:
            upstream = await client.request(
                request.method,
                url,
                content=body,
                headers=headers,
                timeout=timeout_s,
            )
        except httpx.ConnectTimeout:
            # 连接都没建立起来，上游不可达
            last_error = "connect_error"
            if attempt + 1 >= attempts:
                return _failed(502, "upstream_unavailable", last_error)
            continue
        except httpx.TimeoutException:
            # 连上了但没在超时内返回
            last_error = "timeout"
            if attempt + 1 >= attempts:
                return _failed(504, "upstream_timeout", last_error)
            continue
        except httpx.HTTPError:
            last_error = "connect_error"
            if attempt + 1 >= attempts:
                return _failed(502, "upstream_unavailable", last_error)
            continue

        duration_ms = (time.perf_counter() - started) * 1000
        response = Response(
            content=upstream.content,
            status_code=upstream.status_code,
            headers=_filter_headers(dict(upstream.headers)),
        )
        return ForwardResult(
            response=response,
            upstream_status=upstream.status_code,
            duration_ms=duration_ms,
            error="",
        )

    # 理论上不可达，保底返回
    return ForwardResult(
        response=Response(content='{"error":"gateway_internal"}', status_code=500),
        upstream_status=500,
        duration_ms=(time.perf_counter() - started) * 1000,
        error="internal",
    )
