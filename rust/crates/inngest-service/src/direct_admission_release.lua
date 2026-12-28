local state = KEYS[1]
local holds = KEYS[2]
local holder = ARGV[1]
local expected = ARGV[2]
local token = ARGV[3]
local actual = redis.call('HGET', holds, holder)
if not actual then return 'ALREADY_RELEASED' end
if actual ~= expected then return 'STALE' end

local ok, record = pcall(cjson.decode, actual)
local bucket_count = (#KEYS - 2) / 2
if not ok or type(record) ~= 'table' or record.version ~= 1
    or type(record.lease_id) ~= 'string' or type(record.buckets) ~= 'table'
    or #KEYS ~= 2 + bucket_count * 2 or bucket_count ~= math.floor(bucket_count)
    or #record.buckets ~= bucket_count then
  return 'CORRUPT'
end
if record.lease_id ~= token then return 'STALE' end

local members = {}
local used_values = {}
for i, bucket in ipairs(record.buckets) do
  if type(bucket) ~= 'table' or type(bucket.usage) ~= 'string'
      or type(bucket.weight) ~= 'number' or bucket.weight < 1
      or bucket.weight > 2147483647 or bucket.weight ~= math.floor(bucket.weight) then
    return 'CORRUPT'
  end
  local member = holder .. '|' .. tostring(bucket.weight)
  local exists = redis.call('ZSCORE', KEYS[i + 2], member)
  if exists then
    local used = tonumber(redis.call('HGET', state, bucket.usage))
    if not used or used < bucket.weight or used ~= math.floor(used) then return 'CORRUPT' end
    used_values[i] = used
  end
  members[i] = { member, exists and 1 or 0, bucket.usage, bucket.weight }
end
for i, value in ipairs(members) do
  if value[2] == 1 then
    redis.call('ZREM', KEYS[i + 2], value[1])
    local remaining = used_values[i] - value[4]
    if remaining == 0 then redis.call('HDEL', state, value[3])
    else redis.call('HSET', state, value[3], tostring(remaining)) end
    local generation_key = KEYS[2 + bucket_count + i]
    if redis.call('EXISTS', generation_key) == 1 then
      redis.call('INCR', generation_key)
      redis.call('EXPIRE', generation_key, 60)
    end
  end
end
redis.call('HDEL', holds, holder)
return 'RELEASED'
