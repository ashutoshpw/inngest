-- Write an unstarted direct cancellation receipt only if no queue job won the race.
-- All keys share the direct queue hash slot. The final queue fence serializes
-- this check against enqueue scripts that otherwise could create a start item.
local existing = redis.call('HGET', KEYS[3], ARGV[1])
if existing then return {'ALREADY', existing} end

if redis.call('EXISTS', KEYS[5]) == 0 then return {'NOT_READY', ''} end
if redis.call('ZCARD', KEYS[2]) ~= 0 then return {'NEEDS_CLAIM', ''} end
if redis.call('HEXISTS', KEYS[1], ARGV[2]) ~= 0 then
  return {'NEEDS_CLAIM', ''}
end

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
redis.call('HSET', KEYS[3], ARGV[1], ARGV[3])
redis.call('ZADD', KEYS[4], now_ms, ARGV[1])
return {'WRITTEN', ARGV[3]}
