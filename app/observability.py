"""分钟级观测数据：把 Prometheus 的累计计数转成能画图的时间序列。

Prometheus 的计数器是单调递增的累计值，直接画出来只有一条上升的斜线，看不到
"这一分钟发生了什么"。这里每 ``interval_s`` 秒对同一组计数器做一次差值采样，
把增量按采样时刻所在的分钟写进 Redis Hash：

    gw:obs:req:{minute}   field = "{route}|{2xx}"        -> 请求数
    gw:obs:rej:{minute}   field = "{route}|{reason}"     -> 拒绝数
    gw:obs:dur:{minute}   field = "{route}|le=0.05"      -> 直方图各桶计数
                                   "{route}|count"        -> 样本数
                                   "{route}|sum_ms"       -> 总耗时（毫秒整数）

用 ``HINCRBY`` 而不是 ``HSET``，多实例同时上报同一分钟时不会互相覆盖；键上带
``TTL``，观测数据只保留一小时，不与限流状态混在同一批长生命周期键里。

已知边界：增量归入"采样时刻"所在的那一分钟，跨分钟的流量按采样间隔切分，
最坏误差等于一个采样周期。要更精确就得让每个请求自己上报时间戳，那会在数据面
加一次额外的 Redis 写，这里选择牺牲一秒级的边界精度。
"""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict

from app import metrics

KEY_PREFIX = "gw:obs"


def _clock(minute: int) -> str:
    """分钟戳转本地 HH:MM，只用于图表横轴。"""
    return time.strftime("%H:%M", time.localtime(minute * 60))


def _labels(text: str) -> dict[str, str]:
    if not text:
        return {}
    out: dict[str, str] = {}
    for pair in text.split(","):
        key, _, value = pair.partition("=")
        out[key] = value
    return out


class DeltaSampler:
    """把累计指标差分成分钟增量并写入 Redis。"""

    def __init__(self, redis, interval_s: float, retention_s: int) -> None:
        self.redis = redis
        self.interval_s = interval_s
        self.retention_s = retention_s
        self.ticks = 0
        self.last_flush_ts = 0.0
        self.last_error = ""
        self._last = self.snapshot()
        self._task: asyncio.Task | None = None

    @staticmethod
    def snapshot() -> dict[str, float]:
        """拍一次全量累计值。键里带 family 前缀，便于分类时不依赖指标名。

        必须跳过 ``*_created`` 样本：它记录的是指标创建时刻的 epoch 秒，是个常量而
        不是累计量，差值一次就是十几亿，会把窗口请求数直接撑爆。
        """
        out: dict[str, float] = {}
        for family, collector in (
            ("req", metrics.REQUESTS),
            ("rej", metrics.REJECTED),
            ("dur", metrics.DURATION),
        ):
            for family_metric in collector.collect():
                for sample in family_metric.samples:
                    if sample.name.endswith("_created"):
                        continue
                    labels = ",".join(f"{k}={v}" for k, v in sorted(sample.labels.items()))
                    out[f"{family}|{sample.name}|{labels}"] = sample.value
        return out

    @staticmethod
    def classify(deltas: dict[str, float]) -> tuple[dict[str, int], dict[str, int], dict[str, int]]:
        req: dict[str, int] = defaultdict(int)
        rej: dict[str, int] = defaultdict(int)
        dur: dict[str, int] = defaultdict(int)
        for key, delta in deltas.items():
            if delta <= 0:
                continue
            family, name, label_text = key.split("|", 2)
            labels = _labels(label_text)
            step = int(round(delta))
            if family == "req":
                req[f"{labels.get('route', '?')}|{labels.get('status_class', '?')}"] += step
            elif family == "rej":
                rej[f"{labels.get('route', '?')}|{labels.get('reason', '?')}"] += step
            elif family == "dur":
                route = labels.get("route", "?")
                if name.endswith("_bucket"):
                    dur[f"{route}|le={labels.get('le', '+Inf')}"] += step
                elif name.endswith("_count"):
                    dur[f"{route}|count"] += step
                elif name.endswith("_sum"):
                    # 秒转毫秒整数，HINCRBY 不接受浮点
                    dur[f"{route}|sum_ms"] += int(round(delta * 1000))
        return req, rej, dur

    async def flush(
        self,
        req: dict[str, int],
        rej: dict[str, int],
        dur: dict[str, int],
        minute: int | None = None,
    ) -> int:
        minute = int(time.time() // 60) if minute is None else minute
        pipe = self.redis.pipeline()
        written = 0
        for kind, data in (("req", req), ("rej", rej), ("dur", dur)):
            if not data:
                continue
            key = f"{KEY_PREFIX}:{kind}:{minute}"
            for field, value in data.items():
                pipe.hincrby(key, field, value)
            pipe.expire(key, self.retention_s)
            written += 1
        if written:
            await pipe.execute()
        self.last_flush_ts = time.time()
        return written

    async def tick(self) -> None:
        current = self.snapshot()
        deltas = {k: v - self._last.get(k, 0.0) for k, v in current.items()}
        self._last = current
        req, rej, dur = self.classify(deltas)
        try:
            await self.flush(req, rej, dur)
            self.last_error = ""
        except Exception as exc:  # noqa: BLE001
            # 采样失败不能让网关数据面跟着挂，只记录状态供看板展示
            self.last_error = f"{type(exc).__name__}: {exc}"
        self.ticks += 1

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self.interval_s)
            await self.tick()

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        self._task = None

    def status(self) -> dict[str, object]:
        return {
            "interval_s": self.interval_s,
            "retention_s": self.retention_s,
            "ticks": self.ticks,
            "last_flush_ts": round(self.last_flush_ts, 1),
            "running": self._task is not None and not self._task.done(),
            "last_error": self.last_error,
        }


def latency(buckets: dict[str, str]) -> tuple[float | None, float | None, int]:
    """用直方图桶的分钟增量还原近似的 P95 与平均值。

    分位数只能落在桶的上界上，所以返回值是"不超过该值"的近似量；桶边界沿用
    metrics.DURATION 的定义，最细到 5ms、最粗到 5s。
    """
    agg: dict[str, int] = defaultdict(int)
    count = 0
    sum_ms = 0
    for field, raw in buckets.items():
        _, _, tail = field.partition("|")
        value = int(raw)
        if tail == "count":
            count += value
        elif tail == "sum_ms":
            sum_ms += value
        elif tail.startswith("le="):
            agg[tail[3:]] += value
    if count == 0:
        return None, None, 0

    finite = sorted(
        (float(edge), n) for edge, n in agg.items() if edge not in ("+Inf", "inf")
    )
    target = count * 0.95
    cumulative = 0
    p95: float | None = None
    for edge, n in finite:
        cumulative += n
        if cumulative >= target:
            p95 = edge * 1000
            break
    if p95 is None and finite:
        p95 = finite[-1][0] * 1000
    avg = sum_ms / count
    return (round(p95, 2) if p95 is not None else None), round(avg, 2), count


async def collect_series(redis, window_minutes: int) -> dict[str, object]:
    """读最近 window_minutes 分钟（含当前分钟）的序列。"""
    now_minute = int(time.time() // 60)
    minutes = [now_minute - i for i in range(window_minutes - 1, -1, -1)]

    pipe = redis.pipeline()
    for minute in minutes:
        pipe.hgetall(f"{KEY_PREFIX}:req:{minute}")
        pipe.hgetall(f"{KEY_PREFIX}:rej:{minute}")
        pipe.hgetall(f"{KEY_PREFIX}:dur:{minute}")
    raw = await pipe.execute()

    points: list[dict[str, object]] = []
    route_totals: dict[str, int] = defaultdict(int)
    reason_totals: dict[str, int] = defaultdict(int)

    for index, minute in enumerate(minutes):
        req = raw[index * 3]
        rej = raw[index * 3 + 1]
        dur = raw[index * 3 + 2]

        classes: dict[str, int] = defaultdict(int)
        total = 0
        for field, value in req.items():
            route, _, status_class = field.partition("|")
            counted = int(value)
            total += counted
            classes[status_class] += counted
            route_totals[route] += counted

        rejects = 0
        for field, value in rej.items():
            _, _, reason = field.partition("|")
            counted = int(value)
            rejects += counted
            reason_totals[reason] += counted

        p95, avg_ms, samples = latency(dur)
        points.append(
            {
                "minute": minute,
                "ts": minute * 60,
                "label": _clock(minute),
                "total": total,
                "qps": round(total / 60.0, 3),
                "rejects": rejects,
                "classes": dict(classes),
                "p95_ms": p95,
                "avg_ms": avg_ms,
                "samples": samples,
            }
        )

    return {
        "window_minutes": window_minutes,
        "generated_at": int(time.time()),
        "points": points,
        "routes": [
            {"route": route, "total": total}
            for route, total in sorted(route_totals.items(), key=lambda kv: -kv[1])[:8]
        ],
        "reject_reasons": [
            {"reason": reason, "count": count}
            for reason, count in sorted(reason_totals.items(), key=lambda kv: -kv[1])[:8]
        ],
    }


async def stream(request, redis, window_minutes: int, interval_s: float):
    """SSE 数据源：每次产出一份完整窗口快照（dict）。

    这里只产出序列本身，运行态字段（熔断、采样器）由调用方补齐后再序列化成
    SSE 帧——它们每次都要现查 Redis，不属于序列计算的一部分。
    """
    while True:
        if await request.is_disconnected():
            return
        yield await collect_series(redis, window_minutes)
        await asyncio.sleep(interval_s)
