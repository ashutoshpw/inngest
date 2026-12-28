-- Requeue one exact capacity-limited item after a capacity release. Unlike
-- the shared Go requeueByID script, this is fenced by run and generation so a
-- stale waiter cannot move a replacement queue item.
local keyQueueHash            = KEYS[1]
local keyPartitionMap         = KEYS[2]
local keyGlobalPointer        = KEYS[3]
local keyGlobalAccountPointer = KEYS[4]
local keyAccountPartitions    = KEYS[5]
local keyPartitionFn          = KEYS[6]
local keyEarliestPeekTime     = KEYS[7]

local jobID        = ARGV[1]
local jobScore     = tonumber(ARGV[2])
local nowMS        = tonumber(ARGV[3])
local partitionItem = ARGV[4]
local partitionID  = ARGV[5]
local accountID    = ARGV[6]
local expectedRun  = ARGV[7]
local expectedGen  = tonumber(ARGV[8])

-- $include(decode_ulid_time.lua)
-- $include(get_queue_item.lua)
-- $include(update_pointer_score.lua)
-- $include(get_partition_item.lua)
-- $include(ends_with.lua)
-- $include(update_account_queues.lua)
-- $include(enqueue_to_partition.lua)

local item = get_queue_item(keyQueueHash, jobID)
if item == nil then return -1 end
local identifier = type(item.data) == 'table' and item.data.identifier or nil
if type(identifier) ~= 'table' or identifier.runID ~= expectedRun
    or item.genID ~= expectedGen then
  return -3
end

if item.leaseID ~= nil and item.leaseID ~= cjson.null and decode_ulid_time(item.leaseID) > nowMS then
  return -2
end

item.at = jobScore
item.wt = jobScore
item.pt = nil
redis.call("HSET", keyQueueHash, jobID, cjson.encode(item))
redis.call("DEL", keyEarliestPeekTime)
requeue_to_partition(keyPartitionFn, partitionID, partitionItem, keyPartitionMap,
    keyGlobalPointer, keyGlobalAccountPointer, keyAccountPartitions,
    jobScore, jobID, nowMS, accountID)
return 0
