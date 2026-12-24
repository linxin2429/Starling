-- 同一设备的 revision 是十进制正整数，按长度和字典序比较，不把 int64 转成双精度。
local old = redis.call('GET', KEYS[2]) or '0'
if #old < #ARGV[1] or (#old == #ARGV[1] and old < ARGV[1]) then old = ARGV[1] end
redis.call('SET', KEYS[2], old, 'EX', ARGV[2])
local s = redis.call('HMGET', KEYS[1], 'tid', 'did', 'rev', 'node', 'epoch')
if not s[1] then return {} end
return s
