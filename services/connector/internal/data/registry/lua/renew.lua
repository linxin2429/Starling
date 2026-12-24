-- 被写入墓碑的进程不再续租。
if redis.call('GET', KEYS[1]) == 'reaped' then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return 1
