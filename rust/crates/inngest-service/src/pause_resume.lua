-- Resume a waitForEvent pause with a matched event (Go: executor.Resume ->
-- ConsumePause saves the event as the step output and enqueues the next edge).
-- The step was saved as {"data":null} when the opcode was handled and its
-- successor edge is held in the queue until the pause timeout; replace the
-- step output with the event and make that edge due now. Idempotent.
-- KEYS: actions, metadata, queue items, ready, run index, in-progress status,
--       partition pointers, account partition pointers, account pointers
-- ARGV: step id, event JSON, function id, account id
local placeholder = '{"data":null}'
local current = redis.call('HGET', KEYS[1], ARGV[1])
if not current then return 'NO_STEP' end
if current == placeholder then
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
  redis.call('HINCRBY', KEYS[2], 'state_size', #ARGV[2] - #placeholder)
elseif current ~= ARGV[2] then
  return 'CONFLICT'
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
for _, id in ipairs(redis.call('ZRANGE', KEYS[5], 0, -1)) do
  local raw = redis.call('HGET', KEYS[3], id)
  local ready = redis.call('ZSCORE', KEYS[4], id)
  if raw and ready and tonumber(ready) > now then
    local ok, item = pcall(cjson.decode, raw)
    local edge = ok and type(item) == 'table' and item.data and item.data.payload
        and item.data.payload.edge
    if edge and item.leaseID == nil and edge.outgoing == ARGV[1] then
      -- Only move memberships the held enqueue created; never add new ones.
      redis.call('ZADD', KEYS[4], 'XX', now, id)
      redis.call('ZADD', KEYS[5], 'XX', now, id)
      redis.call('ZADD', KEYS[6], 'XX', now, id)
      local pointer = math.floor(now / 1000)
      redis.call('ZADD', KEYS[7], 'XX', 'LT', pointer, ARGV[3])
      redis.call('ZADD', KEYS[8], 'XX', 'LT', pointer, ARGV[3])
      redis.call('ZADD', KEYS[9], 'XX', 'LT', pointer, ARGV[4])
      return 'WOKEN'
    end
  end
end
return 'NOT_WOKEN'
