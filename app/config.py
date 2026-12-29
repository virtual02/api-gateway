"""网关运行配置。所有可调参数都可以用环境变量覆盖，便于压测时切换算法与阈值。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class RouteConfig:
    """一条被代理的路径前缀。"""

    prefix: str
    upstream_path: str
    methods: tuple[str, ...] = ("GET", "POST", "PUT", "PATCH", "DELETE")
    requires_key: bool = True
    # 限流参数：rate=每秒许可数，burst=桶容量（固定/滑动窗口下作为窗口内许可数）
    rate: int = 100
    burst: int = 100
    # 留空表示沿用全局默认算法；显式写 idle 才是完全不限流
    algorithm: str = ""
    timeout_s: float = 3.0
    # 只对幂等方法做失败重试，POST 不重试
    retry_idempotent: bool = True


@dataclass(frozen=True)
class Settings:
    redis_url: str
    upstream_base: str
    # 未命中路由时是否直接 404（False 则全部转发到 upstream 根路径）
    strict_routing: bool = True
    # 默认限流策略，路由未显式覆盖时使用
    default_algorithm: str = "token_bucket"
    default_rate: int = 100
    default_burst: int = 100
    rate_limit_enabled: bool = True
    # 熔断
    breaker_enabled: bool = True
    breaker_min_samples: int = 20
    breaker_fail_threshold: float = 0.5
    breaker_cooldown_s: float = 10.0
    breaker_probe_timeout_s: float = 2.0
    # 转发
    upstream_timeout_s: float = 3.0
    # 鉴权
    api_keys: dict[str, str] = field(default_factory=dict)
    auth_enabled: bool = True
    # 指标
    metrics_enabled: bool = True
    # 观测：累计指标差分成分钟增量的采样周期、看板窗口、分钟桶保留时长
    obs_interval_s: float = 5.0
    obs_window_minutes: int = 15
    obs_retention_s: int = 3600

    @property
    def breaker_cooldown_ms(self) -> int:
        return int(self.breaker_cooldown_s * 1000)

    @property
    def breaker_probe_timeout_ms(self) -> int:
        return int(self.breaker_probe_timeout_s * 1000)


def load_settings() -> Settings:
    keys_raw = _env("GATEWAY_API_KEYS", "demo-key-001:free,demo-key-002:pro")
    api_keys: dict[str, str] = {}
    for item in keys_raw.split(","):
        item = item.strip()
        if not item:
            continue
        key, _, plan = item.partition(":")
        api_keys[key] = plan or "free"

    return Settings(
        redis_url=_env("GATEWAY_REDIS_URL", "redis://127.0.0.1:6379/0"),
        upstream_base=_env("GATEWAY_UPSTREAM", "http://127.0.0.1:9001"),
        strict_routing=_env("GATEWAY_STRICT_ROUTING", "true").lower() == "true",
        default_algorithm=_env("GATEWAY_ALGORITHM", "token_bucket"),
        default_rate=_env_int("GATEWAY_RATE", 100),
        default_burst=_env_int("GATEWAY_BURST", 100),
        rate_limit_enabled=_env("GATEWAY_RATE_LIMIT", "true").lower() == "true",
        breaker_enabled=_env("GATEWAY_BREAKER", "true").lower() == "true",
        breaker_min_samples=_env_int("GATEWAY_BREAKER_MIN_SAMPLES", 20),
        breaker_fail_threshold=_env_float("GATEWAY_BREAKER_FAIL_THRESHOLD", 0.5),
        breaker_cooldown_s=_env_float("GATEWAY_BREAKER_COOLDOWN", 10.0),
        breaker_probe_timeout_s=_env_float("GATEWAY_BREAKER_PROBE_TIMEOUT", 2.0),
        upstream_timeout_s=_env_float("GATEWAY_UPSTREAM_TIMEOUT", 3.0),
        api_keys=api_keys,
        auth_enabled=_env("GATEWAY_AUTH", "true").lower() == "true",
        metrics_enabled=_env("GATEWAY_METRICS", "true").lower() == "true",
        obs_interval_s=_env_float("GATEWAY_OBS_INTERVAL", 5.0),
        obs_window_minutes=_env_int("GATEWAY_OBS_WINDOW", 15),
        obs_retention_s=_env_int("GATEWAY_OBS_RETENTION", 3600),
    )


# 路由表：只覆盖示例需要的三条，其余走默认策略
ROUTES: tuple[RouteConfig, ...] = (
    RouteConfig(prefix="/api/echo", upstream_path="/echo", rate=100, burst=100),
    RouteConfig(prefix="/api/slow", upstream_path="/slow", rate=100, burst=100),
    RouteConfig(prefix="/api/flaky", upstream_path="/flaky", rate=1000, burst=1000),
    # 不带限流的路由，用于对照实验的“裸转发”
    RouteConfig(prefix="/raw", upstream_path="/echo", rate=0, burst=0,
                algorithm="idle"),
)


def resolve_route(path: str, routes: tuple[RouteConfig, ...] = ROUTES) -> RouteConfig | None:
    """最长前缀匹配。"""
    best: RouteConfig | None = None
    for route in routes:
        if path == route.prefix or path.startswith(route.prefix + "/"):
            if best is None or len(route.prefix) > len(best.prefix):
                best = route
    return best


SETTINGS = load_settings()

# 运行时可改的限流配置（存 Redis，改完立即对所有实例生效，不需要重启网关）
LIMIT_CONFIG_KEY = "gw:limit:config"

# 管理面令牌，与数据面的 API Key 分开，避免业务调用方能改自己的配额
ADMIN_TOKEN = _env("GATEWAY_ADMIN_TOKEN", "dev-admin")
