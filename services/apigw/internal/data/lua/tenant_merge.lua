-- 租户封禁条目按版本合并（设计第 6.2 节）：值为 "<状态>:<aggregate_version>"，只接受更大的版本。
-- KEYS[1] = iot:apigw:tenant:states
-- ARGV[1] = 跳变上限（0 表示不设上限：全量列表；事件为 tenant_state.max_version_jump）
-- ARGV[2..] = 每 3 个一组：字段（tenant32）、状态（1 / 2）、版本（十进制，正数）
-- 返回与各组一一对应的结果：1 已写入、0 版本不大于已存版本、2 跳变超过上限（未写入；没有条目时以 0 为基准）
local jump = tonumber(ARGV[1])
local res = {}
for i = 2, #ARGV, 3 do
  local field, state, ver = ARGV[i], ARGV[i + 1], tonumber(ARGV[i + 2])
  local cur = redis.call('HGET', KEYS[1], field)
  local curVer = 0
  if cur then
    curVer = tonumber(string.match(cur, ':(%d+)$')) or 0
  end
  if cur and ver <= curVer then
    res[#res + 1] = 0
  elseif jump > 0 and ver > curVer + jump then
    res[#res + 1] = 2
  else
    redis.call('HSET', KEYS[1], field, state .. ':' .. ARGV[i + 2])
    res[#res + 1] = 1
  end
end
return res
