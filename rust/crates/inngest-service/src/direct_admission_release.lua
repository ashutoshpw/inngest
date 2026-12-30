local state = KEYS[1]
local holds = KEYS[2]
local holder = ARGV[1]
local expected = ARGV[2]
local token = ARGV[3]
local handoff = ARGV[4] == '1'
local protocol_base = handoff and 3 or 2
if handoff then
  local protocol_type = redis.call('TYPE', KEYS[3])
  if type(protocol_type) == 'table' then protocol_type = protocol_type.ok end
  local expected_protocol = ARGV[5]
  if protocol_type ~= 'string'
      or type(expected_protocol) ~= 'string'
      or not string.match(expected_protocol, '^priority%-handoff:v1:[1-9]%d*$')
      or redis.call('GET', KEYS[3]) ~= expected_protocol then
    return 'EPOCH_MISMATCH'
  end
end
local actual = redis.call('HGET', holds, holder)
if not actual then return 'ALREADY_RELEASED' end
if actual ~= expected then return 'STALE' end

local ok, record = pcall(cjson.decode, actual)
local bucket_count = ok and type(record) == 'table' and type(record.buckets) == 'table'
    and #record.buckets or -1
local expected_key_count = protocol_base + bucket_count * (handoff and 6 or 2)
if not ok or type(record) ~= 'table' or record.version ~= 1
    or type(record.lease_id) ~= 'string' or type(record.buckets) ~= 'table'
    or #KEYS ~= expected_key_count or bucket_count < 0 then
  return 'CORRUPT'
end
if record.lease_id ~= token then return 'STALE' end

local members = {}
local used_values = {}
local function key_has_type(key, expected_type)
  local actual_type = redis.call('TYPE', key)
  if type(actual_type) == 'table' then actual_type = actual_type.ok end
  return actual_type == 'none' or actual_type == expected_type
end
for i, bucket in ipairs(record.buckets) do
  if type(bucket) ~= 'table' or type(bucket.usage) ~= 'string'
      or type(bucket.weight) ~= 'number' or bucket.weight < 1
      or bucket.weight > 2147483647 or bucket.weight ~= math.floor(bucket.weight) then
    return 'CORRUPT'
  end
  local member = holder .. '|' .. tostring(bucket.weight)
  local exists = redis.call('ZSCORE', KEYS[protocol_base + i], member)
  local generation_key = KEYS[protocol_base + bucket_count + i]
  if handoff then
    local handoff_offset = protocol_base + 2 * bucket_count + (i - 1) * 4
    if not key_has_type(generation_key, 'string')
        or not key_has_type(KEYS[handoff_offset + 1], 'zset')
        or not key_has_type(KEYS[handoff_offset + 2], 'string')
        or not key_has_type(KEYS[handoff_offset + 3], 'string')
        or not key_has_type(KEYS[handoff_offset + 4], 'string') then
      return 'CORRUPT'
    end
    if redis.call('ZCARD', KEYS[handoff_offset + 1]) > 0
        and redis.call('EXISTS', generation_key) == 0 then
      return 'CORRUPT'
    end
  end
  if exists then
    local used = tonumber(redis.call('HGET', state, bucket.usage))
    if not used or used < bucket.weight or used ~= math.floor(used) then return 'CORRUPT' end
    used_values[i] = used
  end
  members[i] = { member, exists and 1 or 0, bucket.usage, bucket.weight }
end
for i, value in ipairs(members) do
  if value[2] == 1 then
    redis.call('ZREM', KEYS[protocol_base + i], value[1])
    local remaining = used_values[i] - value[4]
    if remaining == 0 then redis.call('HDEL', state, value[3])
    else redis.call('HSET', state, value[3], tostring(remaining)) end
    local generation_key = KEYS[protocol_base + bucket_count + i]
    if redis.call('EXISTS', generation_key) == 1 then
      local next_generation = redis.call('INCR', generation_key)
      redis.call('EXPIRE', generation_key, 60)
      if handoff then
        local handoff_offset = protocol_base + 2 * bucket_count + (i - 1) * 4
        local waiters = KEYS[handoff_offset + 1]
        local pending = KEYS[handoff_offset + 2]
        local reservation = KEYS[handoff_offset + 3]
        local cursor = KEYS[handoff_offset + 4]
        if redis.call('ZCARD', waiters) > 0 then
          redis.call('SET', pending, tostring(next_generation), 'EX', 60)
        else
          redis.call('DEL', pending)
        end
        redis.call('DEL', reservation, cursor)
      end
    end
  end
end
redis.call('HDEL', holds, holder)
return 'RELEASED'
