-- 滑动窗口：用 ZSET 记录每次请求的时间戳，窗口内成员数即当前用量。
-- 不存在固定窗口的“窗口边界双倍突发”问题。
-- KEYS[1] 窗口 key
-- ARGV[1] limit      窗口内许可数
-- ARGV[2] window_ms  窗口长度（毫秒）
-- ARGV[3] now_ms     当前时间戳（毫秒）
-- ARGV[4] member     本次请求的唯一成员（同一毫秒内的并发请求不会互相覆盖）
-- 返回 {allowed(1/0), 窗口内已用, 建议重试毫秒}
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local member = ARGV[4]

-- 先清理滑出窗口的记录，再统计
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)

local used = redis.call('ZCARD', key)
local allowed = 0
local retry_after = 0

if limit <= 0 or used < limit then
  redis.call('ZADD', key, now, member)
  used = used + 1
  allowed = 1
else
  local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  if oldest[2] then
    retry_after = math.ceil(tonumber(oldest[2]) + window - now)
    if retry_after < 0 then
      retry_after = 0
    end
  end
end

redis.call('PEXPIRE', key, window + 1000)
return {allowed, used, retry_after}
