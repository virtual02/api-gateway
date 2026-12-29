-- 熔断结果上报：累计样本、按失败率触发熔断、根据探测结果完成状态迁移。
-- 与 allow 脚本分开，保证“决策”和“记账”各自原子，迟到的结果不会改写已切换的状态。
-- KEYS[1] 熔断器 key
-- ARGV[1] ok('1'|'0')           本次调用是否成功
-- ARGV[2] now_ms                当前时间戳
-- ARGV[3] min_samples           最小样本数，低于它不触发熔断
-- ARGV[4] fail_threshold        失败率阈值 0-1
-- ARGV[5] window                统计窗口（仅用于 key 过期，这里用采样重置实现）
-- 返回 迁移后的状态
local key = KEYS[1]
local ok = ARGV[1] == '1'
local now = tonumber(ARGV[2])
local min_samples = tonumber(ARGV[3])
local threshold = tonumber(ARGV[4])

local state = redis.call('HGET', key, 'state') or 'closed'

if state == 'half_open' then
  redis.call('HDEL', key, 'probe_until')
  if ok then
    redis.call('HSET', key, 'state', 'closed', 'failures', '0', 'total', '0', 'opened_at', '0')
    return 'closed'
  end
  redis.call('HSET', key, 'state', 'open', 'opened_at', tostring(now), 'failures', '0', 'total', '0')
  return 'open'
end

-- 已经熔断期间到达的迟到结果不参与统计，避免旧流量把刚恢复的熔断器再次打翻
if state == 'open' then
  return 'open'
end

local total = redis.call('HINCRBY', key, 'total', 1)
if not ok then
  redis.call('HINCRBY', key, 'failures', 1)
end

local failures = tonumber(redis.call('HGET', key, 'failures') or '0')
if total >= min_samples and failures / total >= threshold then
  redis.call('HSET', key, 'state', 'open', 'opened_at', tostring(now), 'failures', '0', 'total', '0')
  return 'open'
end

return 'closed'
