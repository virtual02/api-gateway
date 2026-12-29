# api-gateway

一个能真实跑起来的轻量 API 网关：**Redis 分布式限流（三种算法）+ 跨实例熔断 + API Key 鉴权 + 反向代理 + Prometheus 指标**。

不是教程复刻：限流的判定与扣减在 Redis Lua 里一次完成，熔断状态在多个网关实例之间共享，
所有结论都有可复跑的测试和压测脚本撑着。

## 能力一览

| 能力 | 实现位置 | 说明 |
|---|---|---|
| 三种限流算法 | `app/lua/*.lua` + `app/limiter.py` | 令牌桶 / 滑动窗口 / 固定窗口，同一套原子脚本 |
| 跨实例熔断 | `app/lua/breaker_*.lua` + `app/breaker.py` | closed → open → half_open，状态在 Redis |
| 鉴权 | `app/auth.py` | API Key 存 Redis Hash，可热更新；被拒请求不产生上游流量 |
| 转发 | `app/proxy.py` | 路径前缀重写、hop-by-hop 头过滤、超时 504 / 不可达 502、仅幂等方法重试 |
| 可观测 | `app/metrics.py` + 访问日志 | `/metrics` Prometheus 格式，每请求一行 JSON 日志 |
| 观测看板 | `app/observability.py` + `app/static/dashboard.html` | 累计指标差分成分钟增量，SSE 实时推送 QPS / P95 / 拒绝原因 / 熔断状态 |
| 运行时调参 | `app/main.py` `/admin/limit` | 改配额和算法不重启，管理面单独令牌保护 |
| 被测上游 | `upstream/main.py` | 回显 / 延迟 / 按失败率 500 / 真实请求计数 |

## 依赖

- Python 3.11+
- Redis（默认 `127.0.0.1:6379`）。仓库不含 `.tools/` 下的 Redis 二进制，本地开发请自备一份放到 `.tools/redis`，或在启动命令里直接换成你自己的 Redis 地址。

## 启动

```powershell
# 1) 启动 Redis（Windows 构建，已在 .tools/redis 下）
Start-Process .tools\redis\redis-server.exe -ArgumentList 'redis.windows.conf' -WorkingDirectory .tools\redis

# 2) 安装依赖
uv sync

# 3) 启动上游与网关
uv run uvicorn upstream.main:app --port 9501
uv run uvicorn app.main:app --port 9500
```

验证一下：

```powershell
curl.exe -H 'X-API-Key: demo-key-001' 'http://127.0.0.1:9500/api/echo/hello'
curl.exe 'http://127.0.0.1:9500/gateway/status'
curl.exe 'http://127.0.0.1:9500/metrics'
```

运行时可改配额：

```powershell
curl.exe -X POST -H 'X-Admin-Token: dev-admin' -H 'Content-Type: application/json' `
  -d '{"algorithm":"token_bucket","rate":10,"burst":10}' 'http://127.0.0.1:9500/admin/limit'
```

## 观测看板

![观测看板：5 分钟窗口 979 请求 / 388 拒绝 / P95 50ms](docs/dashboard.png)

`/metrics` 给的是单调递增的累计值，直接画图只有一条上升的直线，看不出"这一分钟发生了什么"。
`app/observability.py` 每 5 秒对同一组计数器做一次差值采样，把增量写进**当前分钟**的 Redis Hash
（`HINCRBY` + 1 小时 TTL，多实例同时上报同一分钟也不会互相覆盖），查询时按分钟读回还原序列，
分位数用直方图桶的差值近似。

```powershell
# 造一段真实流量：正常转发 / 限流拒绝 / 上游失败三类同时出现
uv run python scripts/make_dashboard_traffic.py --duration 200

# 打开看板（令牌走 URL；业务侧 API Key 拿不到观测数据）
#   http://127.0.0.1:9500/dashboard?token=dev-admin&minutes=5
curl.exe 'http://127.0.0.1:9500/observability/series?token=dev-admin&minutes=5'
```

看板包含四块：吞吐（按状态类堆叠）、P95 与平均延迟、拒绝原因分布、路由用量。数据由
`/observability/stream` 以 SSE 推送，前端不轮询；断线由浏览器自动重连。

实测时踩到的一个坑：Prometheus 的 Counter 除了真正的计数，还会额外导出 `*_created`
样本，它的值是指标创建时刻的 epoch 秒。把这类常量样本当累计量做差值，第一采样就会
产生十几亿的"请求数"，整个窗口被一个假点淹没。`DeltaSampler.snapshot()` 现在显式跳过
`*_created`，`tests/test_observability.py` 里也留了一条量级上界断言，防止只查下界时
这类错误一路绿灯通过。

已知边界：

- 增量归入**采样时刻**所在那一分钟，跨分钟流量最坏误差等于一个采样周期（5s）。
- P95 只能落在直方图桶的边界上，是"不超过该值"的近似量，桶最细 5ms、最粗 5s。
- 观测数据保留 1 小时，与限流/熔断状态分属不同键空间，互不影响。

## 验证

```powershell
uv run pytest -q                      # 40 个用例：算法边界、并发原子性、熔断状态机、链路语义、观测面
uv run python scripts/compare_algorithms.py   # 三算法受控对照（注入时间戳，可复现）
uv run python scripts/load_test.py            # 端到端压测：数上游到底收到多少
uv run python scripts/make_dashboard_traffic.py --duration 200   # 给看板造流量
```

### 实测数据

三算法在同一配额（100/s）下的边界突发对照，用受控时间戳驱动：

| 算法 | 第一波放行 | 第二波放行 | 合计 | 相当于配额 |
|---|---|---|---|---|
| 固定窗口 | 100 | 100 | 200 | **2.00 倍** |
| 令牌桶 | 100 | 19 | 119 | 1.19 倍 |
| 滑动窗口 | 100 | 0 | 100 | 1.00 倍 |

匀速 100/s 持续 3 秒，三种算法都是 300/300，偏差 0——证明严格的那两个不会误伤正常流量。

端到端压测（300 请求，8 进程 × 15 并发，配额 10/s，以"上游实际收到"为准）：

| 场景 | 上游收到 | 网关放行 | 网关 429 |
|---|---|---|---|
| 无限流（对照） | 296 | 296 | 0 |
| 令牌桶 10/s | **21** | 21 | 275 |
| 固定窗口 10/s | 20 | 20 | 276 |
| 滑动窗口 10/s | 10 | 10 | 286 |
| 上游 100% 失败（熔断） | **87** | 0 | 0（503 共 209） |

最后一行：300 个请求打向一个全挂的后端，只有熔断打开前在途的 87 个真正到达上游，
之后 209 个在网关被判 503 直接返回。

## 目录

```
app/
  config.py        路由表、全局配置、运行时覆盖
  limiter.py       三种限流的 Python 封装
  breaker.py       熔断状态机
  auth.py          API Key 鉴权
  proxy.py         转发与错误映射
  metrics.py       Prometheus 指标
  observability.py 分钟增量采样、序列查询、SSE 推送
  main.py          请求编排
  static/          看板页面与本地 ECharts
  lua/             全部原子脚本
upstream/main.py   被压测的 mock 上游
scripts/           对照实验、压测、看板造流量
tests/             40 个用例
docs/design.md     设计说明与取舍
```
