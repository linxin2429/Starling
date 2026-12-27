-- KEYS: 1 吊销水位 2 代标记
-- ARGV: 1 登记时返回的水位 2 权威 revision 3 新代号
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
redis.call('SET', KEYS[2], ARGV[3])
return 1
