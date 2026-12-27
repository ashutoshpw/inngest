-- Native-only cancellation wake. Unlike the legacy score-only wake, this
-- records a per-run signal that queue_consumer checks before sleeping to an
-- item's stored `at`. It never rewrites the queue item: schedule and owner
-- witnesses bind those exact bytes.
--
-- KEYS: queue items, ready, run index, in-progress status, partition pointers,
--       account partition pointers, account pointers, start status, run signal
-- ARGV: function id, account id
-- Returns the number of unleased queue items made due.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local pointer = math.floor(now / 1000)
local woken = 0

-- Run IDs are unique. The expiry bounds stale markers if an owner cannot
-- complete finalization; retries refresh it before another wake.
redis.call('SET', KEYS[9], '1', 'PX', 86400000)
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
