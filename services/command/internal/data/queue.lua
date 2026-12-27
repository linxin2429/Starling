-- 指令创建时间按毫秒排序。同分时按紧凑 mid 的字典序排序。
-- 返回 1 表示新增，2 表示已存在，0 表示队满，容量 0 仅供从 PG 恢复索引。
local key, mid, capacity = KEYS[1], ARGV[1], tonumber(ARGV[2])
local result = 2
if not redis.call('ZSCORE', key, mid) then
    if capacity > 0 and redis.call('ZCARD', key) >= capacity then
        return 0
    end
    redis.call('ZADD', key, ARGV[3], mid)
    result = 1
end
if redis.call('PEXPIRETIME', key) < tonumber(ARGV[4]) then
    redis.call('PEXPIREAT', key, ARGV[4])
end
return result
