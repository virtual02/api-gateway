-- 熔断决策：决定本次请求放行还是直接拒绕，并负责 open -> half_open 的探测放行。
-- 状态与冷却时间全部存在 Redis，因此多个网关实例看到同一份熔断状态。
-- KEYS[1] 熔断器 key
-- ARGV[1] now_ms                当前时间戳
-- ARGV[2] cooldown_ms           熔断保持时长
-- ARGV[3] probe_timeout_ms      单次探测允许的最长等待
-- 返回 {decision('allow'|'reject'), state_before}
local key = KEYS[1]
local now = tonumber(ARGV[1])
local cooldown = tonumber(ARGV[2])
local probe_timeout = tonumber(ARGV[3])

local state = redis.call('HGET', key, 'state') or 'closed'

if state == 'closed' then
  return {'allow', 'closed'}
end

if state == 'open' then
  local opened_at = tonumber(redis.call('HGET', key, 'opened_at') or '0')
  if now - opened_at >= cooldown then
    -- 冷却结束，放行一次探测：升级为 half_open 并给出探测窗口
    redis.call('HSET', key, 'state', 'half_open', 'probe_until', tostring(now + probe_timeout))
    return {'allow', 'half_open'}
  end
  return {'reject', 'open'}
end

-- half_open：探测窗口内继续放行，探测结果回来后再决定去向
local probe_until = tonumber(redis.call('HGET', key, 'probe_until') or '0')
if now <= probe_until then
  return {'allow', 'half_open'}
end

-- 探测请求既没成功也没失败（超时或进程消失），视为失败，重新熔断
redis.call('HSET', key, 'state', 'open', 'opened_at', tostring(now))
redis.call('HDEL', key, 'probe_until')
return {'reject', 'open'}
