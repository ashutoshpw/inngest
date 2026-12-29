-- Compare-and-remove one capacity retry registration. A newer retry for the
-- same job can replace metadata while a release scan is in flight.
local handoff = ARGV[3] == '1'
if #KEYS ~= (handoff and 6 or 4) then return 'INVALID_KEYS' end
local current = redis.call('HGET', KEYS[3], ARGV[1])
if ARGV[2] == '' then
  if current ~= false then return 'CHANGED' end
elseif current ~= ARGV[2] then
  return 'CHANGED'
end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
if handoff then
  redis.call('HDEL', KEYS[5], ARGV[1])
  redis.call('DEL', KEYS[6])
end
if redis.call('ZCARD', KEYS[1]) == 0 then
  redis.call('DEL', KEYS[4])
end
return 'REMOVED'
