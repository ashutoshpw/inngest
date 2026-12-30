local holds = KEYS[1]
local holder = ARGV[1]
local expected = ARGV[2]
local updated_raw = ARGV[3]
local deadline = tonumber(ARGV[4])
local handoff = ARGV[5] == '1'
local bucket_key_count = #KEYS - 1 - (handoff and 1 or 0)
if handoff then
  local protocol_key = KEYS[#KEYS]
  local protocol_type = redis.call('TYPE', protocol_key)
  if type(protocol_type) == 'table' then protocol_type = protocol_type.ok end
  local expected_protocol = ARGV[6]
  if protocol_type ~= 'string'
      or type(expected_protocol) ~= 'string'
      or not string.match(expected_protocol, '^priority%-handoff:v1:[1-9]%d*$')
      or redis.call('GET', protocol_key) ~= expected_protocol then
    return 'EPOCH_MISMATCH'
  end
end
local actual = redis.call('HGET', holds, holder)
if not actual then return 'MISSING' end
if actual ~= expected then return 'STALE' end

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local ok, old = pcall(cjson.decode, actual)
local new_ok, updated = pcall(cjson.decode, updated_raw)
if not ok or not new_ok or type(old) ~= 'table' or type(updated) ~= 'table'
    or old.version ~= 1 or updated.version ~= 1
    or type(old.run_id) ~= 'string' or type(old.job_id) ~= 'string'
    or type(old.lease_id) ~= 'string' or type(old.lease_until_ms) ~= 'number'
    or type(old.buckets) ~= 'table' or #old.buckets ~= bucket_key_count
    or updated.run_id ~= old.run_id or updated.job_id ~= old.job_id
    or updated.lease_until_ms ~= deadline or type(updated.lease_id) ~= 'string'
    or type(updated.buckets) ~= 'table' or #updated.buckets ~= #old.buckets
    or deadline <= now_ms then
  return 'CORRUPT'
end
if old.lease_until_ms <= now_ms then return 'EXPIRED' end

local members = {}
for i, bucket in ipairs(old.buckets) do
  local newer = updated.buckets[i]
  if type(bucket) ~= 'table' or type(bucket.digest) ~= 'string'
      or type(bucket.usage) ~= 'string' or type(bucket.weight) ~= 'number'
      or bucket.weight < 1 or bucket.weight > 2147483647
      or bucket.weight ~= math.floor(bucket.weight)
      or type(newer) ~= 'table' or newer.digest ~= bucket.digest
      or newer.usage ~= bucket.usage or newer.weight ~= bucket.weight then
    return 'CORRUPT'
  end
  local member = holder .. '|' .. tostring(bucket.weight)
  local score = redis.call('ZSCORE', KEYS[i + 1], member)
  if not score or tonumber(score) ~= old.lease_until_ms then return 'EXPIRED' end
  members[i] = member
end
for i, member in ipairs(members) do
  redis.call('ZADD', KEYS[i + 1], deadline, member)
end
redis.call('HSET', holds, holder, updated_raw)
return 'RENEWED'
