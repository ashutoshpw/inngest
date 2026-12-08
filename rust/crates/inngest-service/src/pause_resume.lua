-- Resume a waitForEvent or invoke pause with a matched event (Go:
-- executor.Resume -> ConsumePause saves the resume data as the step output and
-- enqueues the next edge). The step was saved with its timeout result (the
-- placeholder) when the opcode was handled and its
-- successor edge is held in the queue until the pause timeout; replace the
-- step output with the event and make that edge due now. Idempotent.
-- A wait of a parallel batch has no placeholder: the step is pending and its
-- parked item (edge.outgoing = step, no edge.gen) is the held edge. Save the
-- event and clear it from pending (Go: Resume -> SavePending bookkeeping), then
-- drop the item unless nothing is pending (Go: shouldEnqueueDiscovery).
-- KEYS: actions, metadata, queue items, ready, run index, in-progress status,
--       partition pointers, account partition pointers, account pointers,
--       pending steps, stack
-- ARGV: step id, resume data JSON, function id, account id, placeholder (the
--       timeout result saved with the held edge: {"data":null} for a wait, the
--       invoke timeout error for step.invoke)
local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
local function edge_of(raw)
  local ok, item = pcall(cjson.decode, raw)
  if ok and type(item) == 'table' and item.data and item.data.payload and item.data.payload.edge then
    return item.data.payload.edge, item
  end
end
-- Only move memberships the held enqueue created; never add new ones.
local function wake(id, now)
  redis.call('ZADD', KEYS[4], 'XX', now, id)
  redis.call('ZADD', KEYS[5], 'XX', now, id)
  redis.call('ZADD', KEYS[6], 'XX', now, id)
  local pointer = math.floor(now / 1000)
  redis.call('ZADD', KEYS[7], 'XX', 'LT', pointer, ARGV[3])
  redis.call('ZADD', KEYS[8], 'XX', 'LT', pointer, ARGV[3])
  redis.call('ZADD', KEYS[9], 'XX', 'LT', pointer, ARGV[4])
end
if redis.call('SISMEMBER', KEYS[10], ARGV[1]) == 1 then
  for _, id in ipairs(redis.call('ZRANGE', KEYS[5], 0, -1)) do
    local raw = redis.call('HGET', KEYS[3], id)
    if raw then
      local edge, item = edge_of(raw)
      if edge and edge.gen == nil and edge.outgoing == ARGV[1] then
        if item.leaseID ~= nil then return 'LEASED' end
        local saved = redis.call('HGET', KEYS[1], ARGV[1])
        if saved and saved ~= ARGV[2] then return 'CONFLICT' end
        if not saved then
          redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
          redis.call('RPUSH', KEYS[11], ARGV[1])
          redis.call('HINCRBY', KEYS[2], 'state_size', #ARGV[2])
          redis.call('HINCRBY', KEYS[2], 'step_count', 1)
        end
        redis.call('SREM', KEYS[10], ARGV[1])
        if redis.call('SCARD', KEYS[10]) > 0 then
          redis.call('HDEL', KEYS[3], id)
          redis.call('ZREM', KEYS[4], id)
          redis.call('ZREM', KEYS[5], id)
          redis.call('ZREM', KEYS[6], id)
        else
          -- Go: maybeResetForceStepPlan before the discovery runs.
          local rv = tonumber(redis.call('HGET', KEYS[2], 'rv'))
          if rv and rv >= 2 then redis.call('HSET', KEYS[2], 'die', '0') end
          wake(id, now_ms())
        end
        return 'WOKEN'
      end
    end
  end
  return 'NO_STEP'
end
local placeholder = ARGV[5]
local current = redis.call('HGET', KEYS[1], ARGV[1])
if not current then return 'NO_STEP' end
if current == placeholder then
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
  redis.call('HINCRBY', KEYS[2], 'state_size', #ARGV[2] - #placeholder)
elseif current ~= ARGV[2] then
  return 'CONFLICT'
end
local now = now_ms()
for _, id in ipairs(redis.call('ZRANGE', KEYS[5], 0, -1)) do
  local raw = redis.call('HGET', KEYS[3], id)
  local ready = redis.call('ZSCORE', KEYS[4], id)
  if raw and ready and tonumber(ready) > now then
    local edge, item = edge_of(raw)
    if edge and item.leaseID == nil and edge.outgoing == ARGV[1] then
      wake(id, now)
      return 'WOKEN'
    end
  end
end
return 'NOT_WOKEN'
