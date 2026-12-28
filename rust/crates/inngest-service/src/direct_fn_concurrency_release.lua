-- Idempotently release a per-run function semaphore hold after its durable
-- terminal receipt. Missing usage is clamped, matching Go semaphore release.
local state = KEYS[1]
local terminal_receipts = KEYS[2]
local run_field = ARGV[1]
local run_id = ARGV[2]
local account_id = ARGV[3]
local function_id = ARGV[4]
local expected_terminal = ARGV[5]
local expected_hold = ARGV[6]
local start_field = 'start:' .. run_id

local receipt = redis.call('HGET', terminal_receipts, run_id)
if not receipt then return 'NOT_TERMINAL' end
if receipt ~= expected_terminal then return 'TERMINAL_RECEIPT_MISMATCH' end
local encoded = redis.call('HGET', state, run_field)
if not encoded then
  redis.call('HDEL', state, start_field)
  return 'ALREADY_RELEASED'
end
if encoded ~= expected_hold then return 'HOLD_MISMATCH' end
local ok, held = pcall(cjson.decode, encoded)
if not ok or type(held) ~= 'table' or held.version ~= 1
    or type(held.account_id) ~= 'string' or type(held.function_id) ~= 'string'
    or type(held.buckets) ~= 'table' or #held.buckets > 8 then
  return 'INVALID_RECORD'
end
if held.account_id ~= account_id or held.function_id ~= function_id then
  return 'BINDING_MISMATCH'
end
if #KEYS ~= 2 + #held.buckets then return 'INVALID_RECORD' end

for i, bucket in ipairs(held.buckets) do
  if type(bucket) ~= 'table' or type(bucket.usage) ~= 'string'
      or type(bucket.weight) ~= 'number' or bucket.weight < 1
      or bucket.weight > 2147483647 or bucket.weight ~= math.floor(bucket.weight) then
    return 'INVALID_RECORD'
  end
  local generation_key = KEYS[i + 2]
  if redis.call('EXISTS', generation_key) == 1 then
    local generation = tonumber(redis.call('GET', generation_key))
    if not generation or generation < 0 or generation ~= math.floor(generation) then
      return 'INVALID_RECORD'
    end
  end
end
for i, bucket in ipairs(held.buckets) do
  local raw = redis.call('HGET', state, bucket.usage)
  local used = raw and tonumber(raw) or 0
  if not used or used < 0 or used ~= math.floor(used) then return 'INVALID_RECORD' end
  local next_used = math.max(0, used - bucket.weight)
  if next_used == 0 then redis.call('HDEL', state, bucket.usage)
  else redis.call('HSET', state, bucket.usage, tostring(next_used)) end
  local generation_key = KEYS[i + 2]
  if redis.call('EXISTS', generation_key) == 1 then
    redis.call('INCR', generation_key)
    redis.call('EXPIRE', generation_key, 60)
  end
end
redis.call('HDEL', state, run_field)
redis.call('HDEL', state, start_field)
return 'RELEASED'
