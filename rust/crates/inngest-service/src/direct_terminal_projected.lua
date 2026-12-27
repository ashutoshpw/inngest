-- SQL has already committed the exact payload. Keep both acknowledgement
-- writes in the same {queue} slot so a lost reply is safely replayable.
local receipt = redis.call('HGET', KEYS[1], ARGV[1])
if not receipt or receipt ~= ARGV[2] then return 'RECEIPT_MISMATCH' end
local old = redis.call('HGET', KEYS[2], ARGV[1])
if old and old ~= ARGV[3] then return 'DIGEST_MISMATCH' end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
redis.call('ZREM', KEYS[3], ARGV[1])
return 'MARKED'
