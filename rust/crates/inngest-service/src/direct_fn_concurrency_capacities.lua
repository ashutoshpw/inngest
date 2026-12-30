-- Synchronize current function semaphore capacities and remove obsolete
-- capacity fields for a registration, all in the direct queue hash slot.
local state = KEYS[1]
local config_field = ARGV[1]
local encoded = ARGV[2]
local version = tonumber(ARGV[3])
local handoff = ARGV[4] == '1'
if #KEYS ~= (handoff and 2 or 1) then return 'INVALID' end
if handoff then
  local protocol_type = redis.call('TYPE', KEYS[2])
  if type(protocol_type) == 'table' then protocol_type = protocol_type.ok end
  local expected_protocol = ARGV[5]
  if protocol_type ~= 'string'
      or type(expected_protocol) ~= 'string'
      or not string.match(expected_protocol, '^priority%-handoff:v1:[1-9]%d*$')
      or redis.call('GET', KEYS[2]) ~= expected_protocol then
    return 'EPOCH_MISMATCH'
  end
end
local ok, entries = pcall(cjson.decode, encoded)
if not ok or type(entries) ~= 'table' or #entries > 8
    or not version or version < 0 or version > 9007199254740991
    or version ~= math.floor(version) then
  return 'INVALID'
end

local old_encoded = redis.call('HGET', state, config_field)
local old_fields = {}
if old_encoded then
  local old_ok, decoded = pcall(cjson.decode, old_encoded)
  if not old_ok or type(decoded) ~= 'table'
      or type(decoded.version) ~= 'number' or type(decoded.fields) ~= 'table' then
    return 'CORRUPT_REGISTRATION'
  end
  if decoded.version > version then return 'STALE' end
  if decoded.version == version then
    local old = {}
    for _, field in ipairs(decoded.fields) do
      if type(field) ~= 'string' then return 'CORRUPT_REGISTRATION' end
      local old_limit = redis.call('HGET', state, field)
      if not old_limit then return 'CORRUPT_REGISTRATION' end
      old[field] = tonumber(old_limit)
    end
    local current = {}
    for _, entry in ipairs(entries) do
      if type(entry) ~= 'table' or type(entry.field) ~= 'string'
          or type(entry.limit) ~= 'number' or entry.limit < 1
          or entry.limit > 2147483647 or entry.limit ~= math.floor(entry.limit) then
        return 'INVALID'
      end
      current[entry.field] = entry.limit
    end
    for field, limit in pairs(old) do
      if current[field] ~= limit then return 'CONFLICT' end
      current[field] = nil
    end
    if next(current) ~= nil then return 'CONFLICT' end
    return 'OK'
  end
  old_fields = decoded.fields
end

local wanted = {}
local field_names = {}
for _, entry in ipairs(entries) do
  if type(entry) ~= 'table' or type(entry.field) ~= 'string'
      or type(entry.limit) ~= 'number' or entry.limit < 1
      or entry.limit > 2147483647 or entry.limit ~= math.floor(entry.limit) then
    return 'INVALID'
  end
  wanted[entry.field] = entry.limit
  table.insert(field_names, entry.field)
end
for _, field in ipairs(old_fields) do
  if type(field) ~= 'string' then return 'CORRUPT_REGISTRATION' end
  if wanted[field] == nil then redis.call('HDEL', state, field) end
end
for field, limit in pairs(wanted) do redis.call('HSET', state, field, tostring(limit)) end
redis.call('HSET', state, config_field, cjson.encode({version = version, fields = field_names}))
return 'OK'
