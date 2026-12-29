"""Prometheus 指标。网关是流量的必经点，指标就在这里暴露，不需要额外埋点。"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

REGISTRY = CollectorRegistry(auto_describe=True)

REQUESTS = Counter(
    "gateway_requests_total",
    "进入网关的请求总数",
    ["route", "consumer", "status_class"],
    registry=REGISTRY,
)

REJECTED = Counter(
    "gateway_rejected_total",
    "被网关自身拒绝的请求（限流 / 熔断 / 鉴权 / 路由缺失）",
    ["route", "reason"],
    registry=REGISTRY,
)

DURATION = Histogram(
    "gateway_upstream_duration_seconds",
    "网关从收到请求到拿到上游响应的耗时",
    ["route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
    registry=REGISTRY,
)

BREAKER_STATE = Gauge(
    "gateway_breaker_open",
    "上游熔断状态：1=open，0=closed 或 half_open",
    ["upstream"],
    registry=REGISTRY,
)

LIMIT_REMAINING = Gauge(
    "gateway_rate_limit_remaining",
    "最近一次限流判定后桶内剩余许可",
    ["route", "consumer"],
    registry=REGISTRY,
)


def render() -> tuple[bytes, str]:
    return generate_latest(REGISTRY), "text/plain; version=0.0.4; charset=utf-8"


def record_request(route: str, consumer: str, status_code: int) -> None:
    REQUESTS.labels(route=route, consumer=consumer, status_class=f"{status_code // 100}xx").inc()


def record_reject(route: str, reason: str) -> None:
    REJECTED.labels(route=route, reason=reason).inc()


def record_duration(route: str, seconds: float) -> None:
    DURATION.labels(route=route).observe(seconds)


def set_breaker(upstream: str, is_open: bool) -> None:
    BREAKER_STATE.labels(upstream=upstream).set(1 if is_open else 0)


def set_remaining(route: str, consumer: str, remaining: int) -> None:
    LIMIT_REMAINING.labels(route=route, consumer=consumer).set(remaining)
