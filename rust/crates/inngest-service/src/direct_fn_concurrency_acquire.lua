-- Atomically acquire every function semaphore bucket for one direct run.
-- Receipt checks serialize this with direct terminal receipt writes in the
-- same Redis cluster slot, preventing a stale start from reacquiring a hold.
local state = KEYS[1]
local terminal_receipts = KEYS[2]
local run_field = ARGV[1]
local run_id = ARGV[2]
local encoded = ARGV[3]
local handoff = ARGV[4] == '1'
if #KEYS ~= (handoff and 3 or 2) then return 'INVALID_RECORD' end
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

local ok, requested = pcall(cjson.decode, encoded)
if not ok or type(requested) ~= 'table' or requested.version ~= 1
    or type(requested.account_id) ~= 'string'
    or type(requested.function_id) ~= 'string'
    or type(requested.buckets) ~= 'table'
    or #requested.buckets < 1 or #requested.buckets > 8 then
  return 'INVALID_RECORD'
end

if redis.call('HGET', terminal_receipts, run_id) then return 'TERMINAL' end
local old_encoded = redis.call('HGET', state, run_field)
if old_encoded then
  local old_ok, old = pcall(cjson.decode, old_encoded)
  if not old_ok or type(old) ~= 'table' or old.version ~= 1
      or type(old.account_id) ~= 'string' or type(old.function_id) ~= 'string'
      or type(old.buckets) ~= 'table' then
    return 'INVALID_RECORD'
  end
  if old.account_id ~= requested.account_id or old.function_id ~= requested.function_id then
    return 'RUN_BINDING_MISMATCH'
  end
  return 'ALREADY_HELD'
end

local seen = {}
for _, bucket in ipairs(requested.buckets) do
  if type(bucket) ~= 'table' or type(bucket.usage) ~= 'string'
      or type(bucket.capacity) ~= 'string' or type(bucket.limit) ~= 'number'
      or type(bucket.weight) ~= 'number' or bucket.limit < 1
      or bucket.limit > 2147483647 or bucket.weight < 1
      or bucket.weight > 2147483647 or bucket.limit ~= math.floor(bucket.limit)
      or bucket.weight ~= math.floor(bucket.weight) or seen[bucket.usage] then
    return 'INVALID_RECORD'
  end
  seen[bucket.usage] = true
  local capacity_raw = redis.call('HGET', state, bucket.capacity)
  local capacity = capacity_raw and tonumber(capacity_raw) or nil
  if not capacity or capacity ~= bucket.limit then return 'CAPACITY_MISMATCH' end
  local usage_raw = redis.call('HGET', state, bucket.usage)
  local usage = usage_raw and tonumber(usage_raw) or 0
  if not usage or usage < 0 or usage ~= math.floor(usage) then return 'INVALID_RECORD' end
  if usage + bucket.weight > capacity then return 'LIMITED' end
end

-- No writes happened before all constraints were checked. This keeps the
-- multi-semaphore acquisition all-or-nothing under concurrent workers.
for _, bucket in ipairs(requested.buckets) do
  redis.call('HINCRBY', state, bucket.usage, bucket.weight)
end
redis.call('HSET', state, run_field, encoded)
return 'ACQUIRED'
