-- 全量重建开始（设计第 5.7 节）：_gen 不存在时写入随机值，返回当前 _gen（并发重建共用同一个值）。
-- KEYS[1] = iot:apigw:tenant:states；ARGV[1] = 随机的哈希实例标识
redis.call('HSETNX', KEYS[1], '_gen', ARGV[1])
return redis.call('HGET', KEYS[1], '_gen')
