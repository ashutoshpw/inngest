-- Direct async checkpoint: exact dispatch token and owner scope are checked
-- before Go's ResetAttemptsByJobID mutation is applied.
local alphabet = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'
local function lease_expiry(value)
  if type(value) ~= 'string' or #value ~= 26
    or not value:match('^[0-7][0-9A-HJKMNP-TV-Z]+$') then return nil end
  local expiry = 0
  for i = 1, 10 do
    local digit = alphabet:find(value:sub(i, i), 1, true)
    if not digit then return nil end
    expiry = expiry * 32 + digit - 1
  end
  return expiry
end
local function now_ms()
  local time = redis.call('TIME')
  return tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end
local token = redis.call('GET', KEYS[1])
if token ~= ARGV[1] then return -1 end

local raw = redis.call('HGET', KEYS[2], ARGV[2])
if not raw then return -2 end
local ok, item = pcall(cjson.decode, raw)
if not ok or type(item) ~= 'table' or type(item.data) ~= 'table'
  or type(item.data.identifier) ~= 'table' then return -2 end
local id = item.data.identifier
local expiry = lease_expiry(item.leaseID)
if item.id ~= ARGV[2]
  or tonumber(item.genID or 0) ~= tonumber(ARGV[3])
  or item.leaseID ~= ARGV[9]
  or not expiry or expiry <= now_ms()
  or id.runID ~= ARGV[4]
  or item.wfID ~= ARGV[5]
  or item.data.wsID ~= ARGV[7]
  or id.wID ~= ARGV[5]
  or id.aID ~= ARGV[6]
  or id.wsID ~= ARGV[7]
  or id.appID ~= ARGV[8]
  or item.wsID ~= ARGV[7] then return -1 end

item.data.atts = 0
redis.call('HSET', KEYS[2], ARGV[2], cjson.encode(item))
return 1
