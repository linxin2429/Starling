-- 吊销表纪元（ADR-0031 约定 1、3、4）：值为 Valkey TIME 的毫秒数。
-- KEYS[1] = iot:apigw:{rev}:epoch
-- ARGV[1] = "nx"（请求路径：不存在才写入）或 "set"（覆盖：OnGap、DLQ 处置、运维重置）
-- 返回 {当前纪元毫秒数（字符串）, 本次是否写入（1 / 0）}
if ARGV[1] == 'nx' then
  local cur = redis.call('GET', KEYS[1])
  if cur then
    return {cur, 0}
  end
end
local t = redis.call('TIME')
local ms = string.format('%.0f', tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000))
redis.call('SET', KEYS[1], ms)
return {ms, 1}
