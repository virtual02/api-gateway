-- 固定窗口：把时间轴切成等长窗口，每个窗口一个计数器。
-- 实现最简单，但在窗口切换处允许跨窗口的双倍流量，作为对照组保留。
-- key 由调用方按窗口编号拼接，因此天然适配 Redis Cluster 的 key 分布规则。
-- KEYS[1] 窗口计数器 key
-- ARGV[1] limit      窗口内许可数
-- ARGV[2] window_ms  窗口长度（毫秒）
-- ARGV[3] now_ms     当前时间戳（毫秒）
-- 返回 {allowed(1/0), 窗口内已用, 建议重试毫秒}
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

local used = redis.call('INCR', key)
if used == 1 then
  redis.call('PEXPIRE', key, window)
end

local allowed = 0
if limit <= 0 or used <= limit then
  allowed = 1
end

local retry_after = 0
if allowed == 0 then
  retry_after = window - (now % window)
end

return {allowed, used, retry_after}
