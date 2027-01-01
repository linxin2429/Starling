-- 在观察期和判定之间租约可能已由健康进程重建。
-- 已有墓碑也重写，调用方随后的 WAITAOF 才会等到它落盘。
local current = redis.call('GET', KEYS[1])
if current and current ~= 'reaped' then return 0 end
redis.call('SET', KEYS[1], 'reaped', 'EX', 86400)
return 1
