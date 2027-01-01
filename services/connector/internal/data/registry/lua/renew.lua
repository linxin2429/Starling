-- KEYS: 1 节点租约
-- ARGV: 1 租约值 2 TTL 毫秒 3 上次返回的签发时刻，首次为 0
-- 返回本次签发的毫秒时刻，0 表示拒绝。
local current = redis.call('GET', KEYS[1])
if current == 'reaped' then return 0 end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local issued = tonumber(ARGV[3])
-- 键缺失可能是短暂丢失，也可能是墓碑已过期。墓碑保留 24 小时，距上次签发满 12 小时就不再重建。
if not current and issued > 0 and now - issued >= 43200000 then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return now
