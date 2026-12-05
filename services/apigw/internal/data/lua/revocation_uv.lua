-- 用户授权版本下限（设计第 7.1 节）：取 max(旧值, 新值) 后 SET PX，每次写入刷新 TTL。
-- KEYS[1] = iot:apigw:{rev}:uv:<tenant32>:<user32>
-- ARGV[1] = min_user_version（十进制）；ARGV[2] = TTL 毫秒
-- 返回写入后的值
local v = tonumber(ARGV[1])
local cur = tonumber(redis.call('GET', KEYS[1]) or '0') or 0
if cur > v then
  v = cur
end
local s = string.format('%.0f', v)
redis.call('SET', KEYS[1], s, 'PX', ARGV[2])
return s
