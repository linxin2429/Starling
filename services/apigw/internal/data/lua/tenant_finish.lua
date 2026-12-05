-- 全量重建完成（设计第 5.7 节）：_gen 仍等于开始时读到的值才写 _synced（Valkey TIME 毫秒数）；
-- 否则说明重建中途哈希丢失（_gen 随之消失或被新的重建替换），不标记完成。
-- KEYS[1] = iot:apigw:tenant:states；ARGV[1] = 开始时读到的 _gen
-- 返回 1 已完成、0 lost
if redis.call('HGET', KEYS[1], '_gen') ~= ARGV[1] then
  return 0
end
local t = redis.call('TIME')
redis.call('HSET', KEYS[1], '_synced', string.format('%.0f', tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)))
return 1
