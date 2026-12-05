-- 幂等记录（设计第 6.3、7.1 节）：单键哈希，字段 state（p 处理中 / d 已完成 / u 结果未知）、owner、digest、replayable、
-- status、ctype、body。complete、unknown 与 release 只在 owner 一致时生效：租期到期后被其他请求重新占位的键不会被原请求
-- 覆盖或删除。
-- KEYS[1] = iot:apigw:idem:<tenant32>:<hash32>
-- ARGV[1] = 模式：
--   acquire：ARGV[2] owner、ARGV[3] digest、ARGV[4] 租期毫秒；
--            不存在时占位并返回 {'acquired'}，存在时返回 {state, digest, replayable, status, ctype, body}
--   complete：ARGV[2] owner、ARGV[3] TTL 毫秒、ARGV[4] replayable（1 / 0）、ARGV[5] status、ARGV[6] ctype、ARGV[7] body
--   unknown：ARGV[2] owner、ARGV[3] TTL 毫秒
--   release：ARGV[2] owner
--   后三种模式返回 1（已写入）或 0（owner 不一致，未修改）
local mode = ARGV[1]
if mode == 'acquire' then
  local cur = redis.call('HMGET', KEYS[1], 'state', 'digest', 'replayable', 'status', 'ctype', 'body')
  if cur[1] then
    return {cur[1], cur[2] or '', cur[3] or '0', cur[4] or '', cur[5] or '', cur[6] or ''}
  end
  redis.call('DEL', KEYS[1])
  redis.call('HSET', KEYS[1], 'state', 'p', 'owner', ARGV[2], 'digest', ARGV[3])
  redis.call('PEXPIRE', KEYS[1], ARGV[4])
  return {'acquired'}
end
if redis.call('HGET', KEYS[1], 'owner') ~= ARGV[2] then
  return 0
end
if mode == 'release' then
  redis.call('DEL', KEYS[1])
elseif mode == 'unknown' then
  redis.call('HSET', KEYS[1], 'state', 'u')
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
elseif mode == 'complete' then
  if ARGV[4] == '1' then
    redis.call('HSET', KEYS[1], 'state', 'd', 'replayable', '1', 'status', ARGV[5], 'ctype', ARGV[6], 'body', ARGV[7])
  else
    redis.call('HSET', KEYS[1], 'state', 'd', 'replayable', '0')
  end
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
else
  return redis.error_reply('idempotency: unknown mode ' .. tostring(mode))
end
return 1
