-- 即使 epoch 相等也同时核对节点，故障切换后的时钟偏差不能导致误删。
local cur = redis.call('HMGET', KEYS[1], 'epoch', 'node')
if cur[1] == ARGV[1] and cur[2] == ARGV[2] then
  redis.call('DEL', KEYS[1])
  return ''
end
return cur[2] or ''
