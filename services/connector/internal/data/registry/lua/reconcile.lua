-- KEYS: 1 会话条目 2 epoch 计数器 3 吊销水位
-- ARGV: 1 本会话 epoch 2 node 3 计数器 TTL 秒 4 revision 5.. 条目的全部字段与值
local e = tonumber(ARGV[1])
local cur = redis.call('HMGET', KEYS[1], 'epoch', 'node')
if cur[1] then
  if tonumber(cur[1]) > e then return 'superseded' end
  if tonumber(cur[1]) == e and cur[2] == ARGV[2] then return 'ok' end
end
local c = tonumber(redis.call('GET', KEYS[2]) or '0')
if c > e then return 'superseded' end
local wm = redis.call('GET', KEYS[3]) or '0'
if #ARGV[4] < #wm or (#ARGV[4] == #wm and ARGV[4] < wm) then return 'revoked' end
redis.call('DEL', KEYS[1])
redis.call('HSET', KEYS[1], unpack(ARGV, 5))
redis.call('SET', KEYS[2], ARGV[1], 'EX', ARGV[3])
return 'restored'
