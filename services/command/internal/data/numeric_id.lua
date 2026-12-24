-- 丢失计数器后从当前秒数继续，避免从 1 开始重复使用旧的报文标识。
local prior = tonumber(redis.call('GET', KEYS[1]) or '0')
local nextID = math.max(prior + 1, tonumber(ARGV[1]))
if nextID > 4294967295 then
    nextID = 1
end
redis.call('SET', KEYS[1], nextID, 'EX', 86400)
return nextID
