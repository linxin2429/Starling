-- KEYS: 1 会话条目 2 epoch 计数器 3 吊销水位 4 代标记
-- ARGV: 1 期望代号 2 备用新代号 3 revision 4 计数器 TTL 秒
--       5 clientId 6 node 7 tid 8 pid 9 did 10 ts 11 mv
local gen = redis.call('GET', KEYS[4])
if not gen then
  redis.call('SET', KEYS[4], ARGV[2])
  return {'stale', ARGV[2]}
end
if gen ~= ARGV[1] then return {'stale', gen} end

local wm = redis.call('GET', KEYS[3])
if wm and (#ARGV[3] < #wm or (#ARGV[3] == #wm and ARGV[3] < wm)) then return {'revoked', wm} end

local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])
local e = math.max(tonumber(redis.call('GET', KEYS[2]) or '0') + 1, now)
local old = redis.call('HMGET', KEYS[1], 'epoch', 'node')
if old[1] and tonumber(old[1]) >= e then return {'superseded', old[1]} end

local es = string.format('%.0f', e)
redis.call('SET', KEYS[2], es, 'EX', ARGV[4])
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], 'epoch', es, 'node', ARGV[6], 'conn', ARGV[5] .. '#' .. es,
  'tid', ARGV[7], 'pid', ARGV[8], 'did', ARGV[9], 'rev', ARGV[3], 'gw', '', 'ts', ARGV[10], 'mv', ARGV[11])
return {'ok', es, old[1] or '', old[2] or ''}
