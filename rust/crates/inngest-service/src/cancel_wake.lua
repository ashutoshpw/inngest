-- Go executor.Cancel dequeues every queue item of a cancelled run
-- (finalizeRemoveJobs) right away. Here the worker cancels the run from one of
-- its own items (it needs the item's lease to finalize), so every unleased
-- item held in the future (a sleep, waitForEvent or invoke edge, a parked
-- parallel member) is made due now; finalization then removes the rest.
-- Idempotent; only moves memberships the enqueue created.
-- KEYS: queue items, ready (function queue), run index, in-progress status,
--       partition pointers, account partition pointers, account pointers,
--       start status (an item is a member of one of the two status sets)
-- ARGV: function id, account id
-- Returns the number of items made due.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local pointer = math.floor(now / 1000)
local woken = 0
for _, id in ipairs(redis.call('ZRANGE', KEYS[3], 0, -1)) do
  local raw = redis.call('HGET', KEYS[1], id)
  local ready = redis.call('ZSCORE', KEYS[2], id)
  if raw and ready and tonumber(ready) > now then
    local ok, item = pcall(cjson.decode, raw)
    if ok and type(item) == 'table' and item.leaseID == nil then
      redis.call('ZADD', KEYS[2], 'XX', now, id)
      redis.call('ZADD', KEYS[3], 'XX', now, id)
      redis.call('ZADD', KEYS[4], 'XX', now, id)
      redis.call('ZADD', KEYS[8], 'XX', now, id)
      redis.call('ZADD', KEYS[5], 'XX', 'LT', pointer, ARGV[1])
      redis.call('ZADD', KEYS[6], 'XX', 'LT', pointer, ARGV[1])
      redis.call('ZADD', KEYS[7], 'XX', 'LT', pointer, ARGV[2])
      woken = woken + 1
    end
  end
end
return woken
