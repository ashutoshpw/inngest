-- One immutable direct terminal outcome per run. Receipt, queue item, lease
-- index, and pending projection index all share the {queue} Redis Cluster slot.
local existing = redis.call('HGET', KEYS[3], ARGV[1])
if existing then
  if existing == ARGV[9] then return {'ALREADY', existing} end
  return {'CONFLICT', existing}
end

local raw = redis.call('HGET', KEYS[1], ARGV[2])
if not raw or raw ~= ARGV[10] then return {'LOST', ''} end
local ok, item = pcall(cjson.decode, raw)
if not ok or type(item) ~= 'table' or type(item.data) ~= 'table'
    or type(item.data.identifier) ~= 'table' then
  return {'INVALID', ''}
end
local data = item.data
local ident = data.identifier
if item.id ~= ARGV[2] or item.genID ~= tonumber(ARGV[8])
    or item.leaseID ~= ARGV[3] or item.wfID ~= ARGV[4]
    or item.wsID ~= ARGV[6] or data.wsID ~= ARGV[6]
    or ident.runID ~= ARGV[1] or ident.wID ~= ARGV[4]
    or ident.aID ~= ARGV[5] or ident.wsID ~= ARGV[6]
    or ident.appID ~= ARGV[11]
    or (data.kind ~= 'start' and data.kind ~= 'edge'
        and data.kind ~= 'edge-error' and data.kind ~= 'sleep'
        and data.kind ~= 'pause') then
  return {'LOST', ''}
end
local score = redis.call('ZSCORE', KEYS[2], ARGV[2])
if not score or tonumber(score) ~= tonumber(ARGV[7]) then
  return {'LOST', ''}
end
local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
if tonumber(score) <= now_ms then return {'LOST', ''} end

redis.call('HSET', KEYS[3], ARGV[1], ARGV[9])
redis.call('ZADD', KEYS[4], now_ms, ARGV[1])
return {'WRITTEN', ARGV[9]}
