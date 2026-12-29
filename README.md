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

## 验证

```powershell
uv run pytest -q                      # 34 个用例：算法边界、并发原子性、熔断状态机、链路语义
uv run python scripts/compare_algorithms.py   # 三算法受控对照（注入时间戳，可复现）
uv run python scripts/load_test.py            # 端到端压测：数上游到底收到多少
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
  main.py          请求编排
  lua/             全部原子脚本
upstream/main.py   被压测的 mock 上游
scripts/           对照实验与压测
tests/             34 个用例
docs/design.md     设计说明与取舍
```
