-- 令牌桶：按时间连续补充令牌，允许 burst 大小的瞬时突发。
-- 整段逻辑在 Redis 内单线程执行，读取与扣减之间不存在竞态窗口。
-- KEYS[1] 桶的 key
-- ARGV[1] rate      每秒补充的令牌数
-- ARGV[2] capacity  桶容量（最大突发）
-- ARGV[3] now_ms    当前时间戳（毫秒）
-- ARGV[4] cost      本次请求消耗的令牌数
-- 返回 {allowed(1/0), 剩余令牌, 建议重试毫秒}
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

if rate <= 0 or capacity <= 0 then
  return {1, capacity, 0}
end

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local last = tonumber(data[2])

if tokens == nil or last == nil then
  tokens = capacity
  last = now
end

local elapsed = now - last
if elapsed < 0 then
  elapsed = 0
end

tokens = math.min(capacity, tokens + elapsed * rate / 1000.0)

local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = math.ceil((cost - tokens) * 1000.0 / rate)
end

redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'ts', tostring(now))
-- 桶空置两个容量周期后自动回收，避免 key 无限增长
redis.call('PEXPIRE', key, math.ceil(capacity / rate * 2000) + 1000)

return {allowed, math.floor(tokens), retry_after}
