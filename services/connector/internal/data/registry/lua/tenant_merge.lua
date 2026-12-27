-- ARGV：跳变上限（0 为权威同步），随后每三项为租户、状态和版本。
-- 版本全程按十进制整数运算，不能在 2^53 以上发生舍入。
local function larger(a,b)
  return #a > #b or (#a == #b and a > b)
end
local function plus(a,b)
  local sum, carry = '', 0
  local i, j = #a, #b
  while i > 0 or j > 0 or carry > 0 do
    local x = i > 0 and tonumber(string.sub(a,i,i)) or 0
    local y = j > 0 and tonumber(string.sub(b,j,j)) or 0
    local v = x + y + carry
    sum = tostring(v % 10) .. sum
    carry = math.floor(v / 10)
    i, j = i - 1, j - 1
  end
  return sum
end
local out = {}
for i=2,#ARGV,3 do
  local key, state, version = ARGV[i], ARGV[i+1], ARGV[i+2]
  local old = redis.call('HGET',KEYS[1],key) or '0:0'
  local prev = string.match(old, '^[012]:(%d+)$')
  if not prev then return redis.error_reply('invalid tenant state') end
  local result = 'stale'
  if larger(version,prev) then
    if ARGV[1] ~= '0' and larger(version,plus(prev,ARGV[1])) then
      result = 'rejected_jump'
    else
      result = 'applied'
      old = state .. ':' .. version
      redis.call('HSET',KEYS[1],key,old)
    end
  end
  table.insert(out,result)
  table.insert(out,old)
end
return out
