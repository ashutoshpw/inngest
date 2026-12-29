-- Compare-and-remove one capacity retry registration. A newer retry for the
-- same job can replace metadata while a release scan is in flight.
local current = redis.call('HGET', KEYS[3], ARGV[1])
if ARGV[2] == '' then
  if current ~= false then return 'CHANGED' end
elseif current ~= ARGV[2] then
  return 'CHANGED'
end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
if redis.call('ZCARD', KEYS[1]) == 0 then
  redis.call('DEL', KEYS[4])
end
return 'REMOVED'
