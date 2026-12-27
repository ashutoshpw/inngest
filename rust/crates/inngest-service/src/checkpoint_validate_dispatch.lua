-- Recheck a delayed callback at its effect boundary. Return the exact live
-- lease that the following reset-attempts operation must fence against.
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

if redis.call('GET', KEYS[1]) ~= ARGV[1] then return false end
local raw = redis.call('HGET', KEYS[2], ARGV[2])
if not raw then return false end
local ok, item = pcall(cjson.decode, raw)
if not ok or type(item) ~= 'table' or type(item.data) ~= 'table'
  or type(item.data.identifier) ~= 'table' then return false end
local id = item.data.identifier
local expiry = lease_expiry(item.leaseID)
if item.id ~= ARGV[2]
  or tostring(item.genID or '') ~= ARGV[3]
  or not expiry or expiry <= now_ms()
  or item.wfID ~= ARGV[5]
  or item.wsID ~= ARGV[7]
  or item.data.wsID ~= ARGV[7]
  or id.runID ~= ARGV[4]
  or id.wID ~= ARGV[5]
  or id.aID ~= ARGV[6]
  or id.wsID ~= ARGV[7]
  or id.appID ~= ARGV[8] then return false end
return item.leaseID
