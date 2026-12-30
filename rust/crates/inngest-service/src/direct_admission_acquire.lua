-- Atomically admits a claimed start/step item against all of its constraints.
-- Function holds share the direct fn-concurrency hash so the existing durable
-- terminal release path can consume them. Step buckets are lease-scored sets.
local state = KEYS[1]
local terminal_receipts = KEYS[2]
local step_holds = KEYS[3]
local queue_items = KEYS[4]
local ok, plan = pcall(cjson.decode, ARGV[1])
if not ok or type(plan) ~= 'table' or plan.version ~= 1
    or type(plan.run_id) ~= 'string' or type(plan.account_id) ~= 'string'
    or type(plan.function_id) ~= 'string' or type(plan.app_id) ~= 'string'
    or type(plan.function_version) ~= 'number' or plan.function_version < 1
    or plan.function_version ~= math.floor(plan.function_version)
    or type(plan.event_id) ~= 'string' or type(plan.env_id) ~= 'string'
    or type(plan.kind) ~= 'string' or type(plan.job_id) ~= 'string'
    or type(plan.generation_id) ~= 'number' or plan.generation_id < 1
    or plan.generation_id ~= math.floor(plan.generation_id)
    or type(plan.queue_score) ~= 'number' or plan.queue_score ~= math.floor(plan.queue_score)
    or type(plan.holder) ~= 'string'
    or type(plan.lease_id) ~= 'string' or type(plan.lease_until_ms) ~= 'number'
    or type(plan.start) ~= 'boolean' or type(plan.buckets) ~= 'table'
    or #plan.buckets > 8 then
  return 'INVALID_PLAN'
end

local seconds, micros = unpack(redis.call('TIME'))
local now_ms = tonumber(seconds) * 1000 + math.floor(tonumber(micros) / 1000)
if plan.lease_until_ms <= now_ms then return 'LEASE_EXPIRED' end
if redis.call('HEXISTS', terminal_receipts, plan.run_id) == 1 then return 'TERMINAL' end

-- Bind the all-or-nothing constraint writes to the exact native queue claim
-- in this Redis transaction. A preflight alone leaves a race where an item is
-- replaced after the SQL/queue read but before a throttle token is consumed.
local queue_raw = redis.call('HGET', queue_items, plan.job_id)
if not queue_raw then return 'QUEUE_CLAIM_CHANGED' end
local queue_ok, queued = pcall(cjson.decode, queue_raw)
local identifier = queue_ok and type(queued) == 'table' and type(queued.data) == 'table'
    and queued.data.identifier or nil
if not queue_ok or type(queued) ~= 'table' or queued.id ~= plan.job_id
    or queued.leaseID ~= plan.lease_id or queued.genID ~= plan.generation_id
    or queued.wfID ~= plan.function_id or queued.wsID ~= plan.env_id
    or type(queued.data) ~= 'table' or queued.data.kind ~= plan.kind
    or queued.data.wsID ~= plan.env_id or type(identifier) ~= 'table'
    or identifier.runID ~= plan.run_id or identifier.aID ~= plan.account_id
    or identifier.wID ~= plan.function_id or identifier.wsID ~= plan.env_id
    or identifier.appID ~= plan.app_id or identifier.wv ~= plan.function_version
    or identifier.evtID ~= plan.event_id then
  return 'QUEUE_CLAIM_CHANGED'
end

local throttle = plan.throttle
if throttle ~= cjson.null and throttle ~= nil then
  if type(throttle) ~= 'table' or type(throttle.key) ~= 'string'
      or type(throttle.limit) ~= 'number' or type(throttle.burst) ~= 'number'
      or type(throttle.period_ms) ~= 'number' or throttle.limit < 1
      or throttle.limit > 2147483647 or throttle.burst < 0
      or throttle.burst > 2147483647 or throttle.period_ms < 0
      or throttle.limit ~= math.floor(throttle.limit)
      or throttle.burst ~= math.floor(throttle.burst)
      or throttle.period_ms ~= math.floor(throttle.period_ms) then
    return 'INVALID_PLAN'
  end
end

local step_count = #plan.buckets
local function_hold = plan.function_hold
local function_count = 0
if function_hold ~= cjson.null and function_hold ~= nil
    and type(function_hold) == 'table' and type(function_hold.buckets) == 'table' then
  function_count = #function_hold.buckets
end
local handoff = plan.priority_handoff == true
local resource_count = step_count + function_count
local base_key_count = 5 + 5 * step_count + 4 * function_count
if #KEYS ~= base_key_count + (handoff and (4 * resource_count + 2) or 0) then
  return 'INVALID_PLAN'
end
local manifest_key = handoff and KEYS[base_key_count + 4 * resource_count + 1] or nil
local protocol_key = handoff and KEYS[base_key_count + 4 * resource_count + 2] or nil
if handoff then
  local protocol_type = redis.call('TYPE', protocol_key)
  if type(protocol_type) == 'table' then protocol_type = protocol_type.ok end
  local expected_protocol = ARGV[2]
  if protocol_type ~= 'string'
      or type(expected_protocol) ~= 'string'
      or not string.match(expected_protocol, '^priority%-handoff:v1:[1-9]%d*$')
      or redis.call('GET', protocol_key) ~= expected_protocol then
    return 'HANDOFF_EPOCH_MISMATCH'
  end
end

local function handoff_keys(kind, i)
  if not handoff then return nil, nil, nil, nil end
  local resource_index = kind == 'STEP' and i or step_count + i
  local eligibility_base = base_key_count
  return KEYS[eligibility_base + resource_index],
      KEYS[eligibility_base + resource_count + resource_index],
      KEYS[eligibility_base + 2 * resource_count + resource_index],
      KEYS[eligibility_base + 3 * resource_count + resource_index]
end

local function waiter_keys(kind, i)
  local eligibility, pending, reservation, cursor = handoff_keys(kind, i)
  if kind == 'STEP' then
    return KEYS[4 + step_count + i], KEYS[4 + 2 * step_count + i],
        KEYS[4 + 3 * step_count + i], KEYS[4 + 4 * step_count + i],
        eligibility, pending, reservation, cursor
  end
  return KEYS[4 + 5 * step_count + i], KEYS[4 + 5 * step_count + function_count + i],
      KEYS[4 + 5 * step_count + 2 * function_count + i],
      KEYS[4 + 5 * step_count + 3 * function_count + i],
      eligibility, pending, reservation, cursor
end

local function key_has_type(key, expected)
  local actual = redis.call('TYPE', key)
  if type(actual) == 'table' then actual = actual.ok end
  return actual == 'none' or actual == expected
end

local function parse_bounded_uint(value, maximum)
  if type(value) ~= 'string' or (value ~= '0' and not string.match(value, '^[1-9]%d*$')) then
    return nil
  end
  if #value > #maximum or (#value == #maximum and value > maximum) then return nil end
  return tonumber(value)
end

local function valid_step_bucket(bucket)
  return type(bucket) == 'table' and type(bucket.digest) == 'string'
      and type(bucket.usage) == 'string' and type(bucket.limit) == 'number'
      and type(bucket.weight) == 'number' and bucket.limit >= 1
      and bucket.limit <= 2147483647 and bucket.weight >= 1
      and bucket.weight <= 2147483647 and bucket.limit == math.floor(bucket.limit)
      and bucket.weight == math.floor(bucket.weight)
end

for _, bucket in ipairs(plan.buckets) do
  if not valid_step_bucket(bucket) then return 'INVALID_PLAN' end
end
if function_hold ~= cjson.null and function_hold ~= nil then
  if type(function_hold) ~= 'table' or function_hold.version ~= 1
      or function_hold.account_id ~= plan.account_id
      or function_hold.function_id ~= plan.function_id
      or type(function_hold.buckets) ~= 'table' or #function_hold.buckets < 1
      or #function_hold.buckets > 8 then
    return 'INVALID_PLAN'
  end
  local seen = {}
  for _, bucket in ipairs(function_hold.buckets) do
    if type(bucket) ~= 'table' or type(bucket.usage) ~= 'string'
        or type(bucket.capacity) ~= 'string' or type(bucket.limit) ~= 'number'
        or type(bucket.weight) ~= 'number' or bucket.limit < 1
        or bucket.limit > 2147483647 or bucket.weight < 1
        or bucket.weight > 2147483647 or bucket.limit ~= math.floor(bucket.limit)
        or bucket.weight ~= math.floor(bucket.weight) or seen[bucket.usage] then
      return 'INVALID_PLAN'
    end
    seen[bucket.usage] = true
  end
end

if not key_has_type(state, 'hash') or not key_has_type(terminal_receipts, 'hash')
    or not key_has_type(step_holds, 'hash') or not key_has_type(queue_items, 'hash') then
  return 'CORRUPT_STATE'
end
for i = 1, step_count do
  if not key_has_type(KEYS[4 + i], 'zset') then return 'CORRUPT_STATE' end
  local waiters, priority, metadata, generation, eligibility, pending, reservation, cursor =
      waiter_keys('STEP', i)
  if not key_has_type(waiters, 'zset') or not key_has_type(priority, 'zset')
      or not key_has_type(metadata, 'hash') or not key_has_type(generation, 'string') then
    return 'CORRUPT_STATE'
  end
  if handoff and (not key_has_type(eligibility, 'hash')
      or not key_has_type(pending, 'string') or not key_has_type(reservation, 'string')
      or not key_has_type(cursor, 'string')) then
    return 'CORRUPT_STATE'
  end
end
for i = 1, function_count do
  local waiters, priority, metadata, generation, eligibility, pending, reservation, cursor =
      waiter_keys('FUNCTION', i)
  if not key_has_type(waiters, 'zset') or not key_has_type(priority, 'zset')
      or not key_has_type(metadata, 'hash') or not key_has_type(generation, 'string') then
    return 'CORRUPT_STATE'
  end
  if handoff and (not key_has_type(eligibility, 'hash')
      or not key_has_type(pending, 'string') or not key_has_type(reservation, 'string')
      or not key_has_type(cursor, 'string')) then
    return 'CORRUPT_STATE'
  end
end
local throttle_enabled = plan.start and throttle ~= cjson.null and throttle ~= nil
    and throttle.period_ms > 0
if throttle_enabled and not key_has_type(KEYS[base_key_count], 'string') then
  return 'CORRUPT_STATE'
end
if handoff and not key_has_type(manifest_key, 'string') then return 'CORRUPT_STATE' end

local handoff_requirements = {}

local function reservation_belongs_to_plan(reservation_key)
  if not handoff then return true end
  local raw_reservation = redis.call('GET', reservation_key)
  if not raw_reservation then return true end
  local reservation_ok, held = pcall(cjson.decode, raw_reservation)
  return reservation_ok and type(held) == 'table' and held.version == 1
      and held.job_id == plan.job_id and held.run_id == plan.run_id
      and held.queue_generation == plan.generation_id and held.score == plan.queue_score
end

local function clear_waiters()
  for i = 1, step_count do
    local waiters, priority, metadata, generation, eligibility, pending, reservation, cursor =
        waiter_keys('STEP', i)
    redis.call('ZREM', waiters, plan.job_id)
    redis.call('ZREM', priority, plan.job_id)
    redis.call('HDEL', metadata, plan.job_id)
    if handoff then redis.call('HDEL', eligibility, plan.job_id) end
    if redis.call('ZCARD', waiters) == 0 then
      if handoff then
        if reservation_belongs_to_plan(reservation) then
          redis.call('DEL', generation, pending, reservation, cursor)
        end
      else
        redis.call('DEL', generation)
      end
    end
  end
  for i = 1, function_count do
    local waiters, priority, metadata, generation, eligibility, pending, reservation, cursor =
        waiter_keys('FUNCTION', i)
    redis.call('ZREM', waiters, plan.job_id)
    redis.call('ZREM', priority, plan.job_id)
    redis.call('HDEL', metadata, plan.job_id)
    if handoff then redis.call('HDEL', eligibility, plan.job_id) end
    if redis.call('ZCARD', waiters) == 0 then
      if handoff then
        if reservation_belongs_to_plan(reservation) then
          redis.call('DEL', generation, pending, reservation, cursor)
        end
      else
        redis.call('DEL', generation)
      end
    end
  end
  if handoff then redis.call('DEL', manifest_key) end
end

local function register_waiter(kind, i, usage)
  local waiters, priority, metadata, generation_key, eligibility, pending, reservation, cursor =
      waiter_keys(kind, i)
  redis.call('SET', generation_key, '0', 'NX', 'EX', 60)
  redis.call('EXPIRE', generation_key, 60)
  local generation = redis.call('GET', generation_key)
  if not parse_bounded_uint(generation, '9007199254740991') then return nil end
  redis.call('ZADD', waiters, now_ms + 60000, plan.job_id)
  redis.call('ZADD', priority, plan.queue_score, plan.job_id)
  redis.call('HSET', metadata, plan.job_id,
      plan.run_id .. '|' .. tostring(plan.generation_id + 1) .. '|' .. generation)
  if handoff then
    local waiter_metadata = plan.run_id .. '|' .. tostring(plan.generation_id + 1) .. '|' .. generation
    redis.call('HSET', eligibility, plan.job_id,
        cjson.encode({version = 1, requirements = handoff_requirements}))
    redis.call('SET', manifest_key, cjson.encode({
      version = 1,
      job_id = plan.job_id,
      run_id = plan.run_id,
      queue_generation = plan.generation_id + 1,
      score = plan.queue_score,
      metadata = waiter_metadata,
      requirements = handoff_requirements,
    }), 'EX', 60)
    if redis.call('EXISTS', reservation) == 0 then redis.call('DEL', cursor) end
  end
  redis.call('EXPIRE', waiters, 60)
  redis.call('EXPIRE', priority, 60)
  redis.call('EXPIRE', metadata, 60)
  if handoff then redis.call('EXPIRE', eligibility, 60) end
  return generation
end

local run_field = 'run:' .. plan.run_id
local start_field = 'start:' .. plan.run_id
local start_binding = plan.account_id .. '|' .. plan.function_id
local start_marked = false
if throttle_enabled and function_hold ~= cjson.null and function_hold ~= nil then
  -- The durable run hold itself marks a throttled start as admitted.
  start_marked = redis.call('HEXISTS', state, run_field) == 1
elseif throttle_enabled then
  local marker = redis.call('HGET', state, start_field)
  if marker then
    if marker ~= start_binding then return 'RUN_BINDING_MISMATCH' end
    start_marked = true
  end
end

local new_run_hold = false
if function_hold ~= cjson.null and function_hold ~= nil then
  if type(function_hold) ~= 'table' or function_hold.version ~= 1
      or function_hold.account_id ~= plan.account_id
      or function_hold.function_id ~= plan.function_id
      or type(function_hold.buckets) ~= 'table' or #function_hold.buckets < 1
      or #function_hold.buckets > 8 then
    return 'INVALID_PLAN'
  end
  local old_run = redis.call('HGET', state, run_field)
  if old_run then
    local old_ok, old = pcall(cjson.decode, old_run)
    if not old_ok or type(old) ~= 'table' or old.version ~= 1
        or type(old.account_id) ~= 'string' or type(old.function_id) ~= 'string'
        or type(old.buckets) ~= 'table' then
      return 'CORRUPT_STATE'
    end
    if old.account_id ~= plan.account_id or old.function_id ~= plan.function_id then
      return 'RUN_BINDING_MISMATCH'
    end
  else
    if start_marked then return 'CORRUPT_STATE' end
    new_run_hold = true
  end
end

handoff_requirements = {}
if handoff then
  for i, bucket in ipairs(plan.buckets) do
    local waiters, priority, metadata, generation, eligibility, pending, reservation, cursor =
        waiter_keys('STEP', i)
    table.insert(handoff_requirements, {
      usage = bucket.usage,
      limit = bucket.limit,
      weight = bucket.weight,
      capacity = '',
      waiters = waiters,
      priority = priority,
      metadata = metadata,
      generation = generation,
      eligibility = eligibility,
      pending = pending,
      reservation = reservation,
      cursor = cursor,
    })
  end
  if function_hold ~= cjson.null and function_hold ~= nil then
    for i, bucket in ipairs(function_hold.buckets) do
      local waiters, priority, metadata, generation, eligibility, pending, reservation, cursor =
          waiter_keys('FUNCTION', i)
      table.insert(handoff_requirements, {
        usage = bucket.usage,
        limit = bucket.limit,
        weight = new_run_hold and bucket.weight or 0,
        capacity = bucket.capacity,
        waiters = waiters,
        priority = priority,
        metadata = metadata,
        generation = generation,
        eligibility = eligibility,
        pending = pending,
        reservation = reservation,
        cursor = cursor,
      })
    end
  end
end

local requirement_fields = {
  'usage', 'limit', 'weight', 'capacity', 'waiters', 'priority', 'metadata',
  'generation', 'eligibility', 'pending', 'reservation', 'cursor',
}

local function requirements_equal(left, right)
  if type(left) ~= 'table' or type(right) ~= 'table' or #left ~= #right then
    return false
  end
  for index, requirement in ipairs(left) do
    local other = right[index]
    if type(requirement) ~= 'table' or type(other) ~= 'table' then return false end
    for _, field in ipairs(requirement_fields) do
      if requirement[field] ~= other[field] then return false end
    end
  end
  return true
end

local function valid_handoff_requirement(requirement)
  return type(requirement) == 'table' and type(requirement.usage) == 'string'
      and type(requirement.limit) == 'number' and requirement.limit >= 1
      and requirement.limit <= 2147483647 and requirement.limit == math.floor(requirement.limit)
      and type(requirement.weight) == 'number' and requirement.weight >= 0
      and requirement.weight <= 2147483647 and requirement.weight == math.floor(requirement.weight)
      and type(requirement.capacity) == 'string' and type(requirement.waiters) == 'string'
      and type(requirement.priority) == 'string' and type(requirement.metadata) == 'string'
      and type(requirement.generation) == 'string' and type(requirement.eligibility) == 'string'
      and type(requirement.pending) == 'string' and type(requirement.reservation) == 'string'
      and type(requirement.cursor) == 'string'
end

local function same_handoff_identity(left, right)
  return type(left) == 'table' and type(right) == 'table'
      and left.version == 1 and right.version == 1
      and left.job_id == right.job_id and left.run_id == right.run_id
      and left.queue_generation == right.queue_generation and left.score == right.score
      and left.metadata == right.metadata
      and requirements_equal(left.requirements, right.requirements)
end

local function clear_changed_manifest()
  if not handoff then return true end
  local raw_manifest = redis.call('GET', manifest_key)
  if not raw_manifest then return true end
  local manifest_ok, manifest = pcall(cjson.decode, raw_manifest)
  if not manifest_ok or type(manifest) ~= 'table' or manifest.version ~= 1
      or type(manifest.job_id) ~= 'string' or type(manifest.run_id) ~= 'string'
      or type(manifest.queue_generation) ~= 'number' or type(manifest.score) ~= 'number'
      or type(manifest.metadata) ~= 'string' or type(manifest.requirements) ~= 'table'
      or #manifest.requirements < 1 or #manifest.requirements > 16 then
    return false
  end
  if manifest.job_id == plan.job_id and manifest.run_id == plan.run_id
      and (manifest.queue_generation == plan.generation_id
          or manifest.queue_generation == plan.generation_id + 1)
      and manifest.score == plan.queue_score
      and requirements_equal(manifest.requirements, handoff_requirements) then
    return true
  end

  local cleanup = {}
  for _, requirement in ipairs(manifest.requirements) do
    if not valid_handoff_requirement(requirement)
        or not key_has_type(requirement.waiters, 'zset')
        or not key_has_type(requirement.priority, 'zset')
        or not key_has_type(requirement.metadata, 'hash')
        or not key_has_type(requirement.generation, 'string')
        or not key_has_type(requirement.eligibility, 'hash')
        or not key_has_type(requirement.pending, 'string')
        or not key_has_type(requirement.reservation, 'string')
        or not key_has_type(requirement.cursor, 'string') then
      return false
    end
    local current_metadata = redis.call('HGET', requirement.metadata, manifest.job_id)
    local raw_reservation = redis.call('GET', requirement.reservation)
    local matches = false
    if raw_reservation then
      local reservation_ok, held = pcall(cjson.decode, raw_reservation)
      if not reservation_ok or type(held) ~= 'table' then return false end
      matches = same_handoff_identity(held, manifest)
    end
    local generation = redis.call('GET', requirement.generation)
    if generation and not parse_bounded_uint(generation, '9007199254740991') then return false end
    table.insert(cleanup, {
      requirement = requirement,
      current_metadata = current_metadata,
      matches = matches,
    })
  end

  for _, entry in ipairs(cleanup) do
    local requirement = entry.requirement
    if entry.current_metadata == manifest.metadata then
      redis.call('ZREM', requirement.waiters, manifest.job_id)
      redis.call('ZREM', requirement.priority, manifest.job_id)
      redis.call('HDEL', requirement.metadata, manifest.job_id)
      redis.call('HDEL', requirement.eligibility, manifest.job_id)
      redis.call('DEL', requirement.cursor)
    end
    if entry.matches then
      redis.call('DEL', requirement.reservation, requirement.cursor)
      if redis.call('ZCARD', requirement.waiters) > 0 then
        local generation = redis.call('GET', requirement.generation) or '0'
        redis.call('SET', requirement.pending, generation, 'EX', 60)
      else
        redis.call('DEL', requirement.pending, requirement.generation)
      end
    elseif redis.call('ZCARD', requirement.waiters) == 0
        and redis.call('EXISTS', requirement.reservation) == 0 then
      redis.call('DEL', requirement.pending, requirement.generation, requirement.cursor)
    end
  end
  redis.call('DEL', manifest_key)
  return true
end

if handoff and not clear_changed_manifest() then return 'CORRUPT_STATE' end

local function reservation_matches(kind, i)
  if not handoff then return true end
  local _, priority, metadata, generation, _, pending, reservation = waiter_keys(kind, i)
  local pending_generation = redis.call('GET', pending)
  if not pending_generation then return true end
  local raw_reservation = redis.call('GET', reservation)
  if not raw_reservation then return false end
  local reservation_ok, held = pcall(cjson.decode, raw_reservation)
  if not reservation_ok or type(held) ~= 'table' or held.version ~= 1 then return false end
  local raw_metadata = redis.call('HGET', metadata, plan.job_id)
  local indexed_score = redis.call('ZSCORE', priority, plan.job_id)
  local current_generation = redis.call('GET', generation)
  return held.job_id == plan.job_id and held.run_id == plan.run_id
      and held.queue_generation == plan.generation_id and held.score == plan.queue_score
      and held.metadata == raw_metadata and indexed_score
      and tonumber(indexed_score) == plan.queue_score
      and requirements_equal(held.requirements, handoff_requirements)
      and tonumber(held.capacity_generation) == tonumber(pending_generation)
      and current_generation == pending_generation
end

-- A retry of a start that was already admitted does not consume another
-- throttle token. It still must obtain its current step lease below.
local remove_expired_holder = false
local old_holder = redis.call('HGET', step_holds, plan.holder)
if old_holder then
  local old_ok, old = pcall(cjson.decode, old_holder)
  if not old_ok or type(old) ~= 'table' or old.version ~= 1
      or type(old.run_id) ~= 'string' or type(old.job_id) ~= 'string'
      or type(old.lease_id) ~= 'string' or type(old.lease_until_ms) ~= 'number'
      or type(old.buckets) ~= 'table' then
    return 'CORRUPT_STATE'
  end
  if old.run_id ~= plan.run_id or old.job_id ~= plan.job_id then return 'HOLDER_MISMATCH' end
  if old.lease_id == plan.lease_id then
    if old.lease_until_ms <= now_ms or #old.buckets ~= #plan.buckets then
      return 'CORRUPT_STATE'
    end
    for i, bucket in ipairs(plan.buckets) do
      local stored = old.buckets[i]
      if type(stored) ~= 'table' or stored.digest ~= bucket.digest
          or stored.usage ~= bucket.usage or stored.weight ~= bucket.weight then
        return 'HOLDER_MISMATCH'
      end
    end
    -- Acquisition writes step, function hold, and throttle replay marker in
    -- one Lua transaction. Seeing a step hold without the paired start state
    -- means state was partially lost and must not silently bypass a limit.
    if new_run_hold
        or (throttle_enabled and function_hold == cjson.null and not start_marked) then
      return 'CORRUPT_STATE'
    end
    return 'ALREADY_HELD'
  end
  if old.lease_until_ms > now_ms then
    return 'LEASE_CONFLICT'
  end
  remove_expired_holder = true
end

local old_throttle = nil
local throttle_key = KEYS[base_key_count]
throttle_enabled = throttle_enabled and not start_marked
if throttle_enabled then
  old_throttle = redis.call('GET', throttle_key)
end

-- Validate/prune every step bucket, then check every function bucket and the
-- GCRA throttle. No capacity, run-hold or throttle writes happen before all
-- admission checks pass.
local prune_limit = 256
local pruned_buckets = {}
local function with_pruned_buckets(result)
  if #pruned_buckets == 0 then return result end
  local indexes = {}
  for i, index in ipairs(pruned_buckets) do indexes[i] = tostring(index) end
  return 'PRUNED:' .. table.concat(indexes, ',') .. '|' .. result
end

-- Read and validate every bounded expiry page before the first prune write.
-- Redis scripts are atomic with respect to other clients, but command errors do
-- not roll back earlier writes in the same script.
local bucket_preflight = {}
for i, bucket in ipairs(plan.buckets) do
  local expired = redis.call('ZRANGEBYSCORE', KEYS[4 + i], '-inf', now_ms,
      'LIMIT', 0, prune_limit + 1)
  local prune_count = math.min(#expired, prune_limit)
  local pruned_weight = 0
  for j = 1, prune_count do
    local holder, raw_weight = string.match(expired[j], '^(.-)|(%d+)$')
    local weight = raw_weight and tonumber(raw_weight) or nil
    if not holder or holder == '' or not weight or weight < 1
        or weight > 2147483647 or weight ~= math.floor(weight) then
      return 'CORRUPT_STATE'
    end
    pruned_weight = pruned_weight + weight
  end

  local raw_used = redis.call('HGET', state, bucket.usage)
  local used = 0
  if raw_used then
    used = parse_bounded_uint(raw_used, '2147483647')
    if not used then return 'CORRUPT_STATE' end
  end
  if used < pruned_weight then return 'CORRUPT_STATE' end

  local signal_generation = false
  if prune_count > 0 then
    local _, _, _, generation_key = waiter_keys('STEP', i)
    local raw_generation = redis.call('GET', generation_key)
    signal_generation = raw_generation ~= false and raw_generation ~= nil
    if signal_generation and not parse_bounded_uint(raw_generation, '9007199254740990') then
      return 'CORRUPT_STATE'
    end
  end

  bucket_preflight[i] = {
    expired = expired,
    prune_count = prune_count,
    pruned_weight = pruned_weight,
    used = used,
    signal_generation = signal_generation,
  }
end

-- Function counters and capacities also feed writes later in this script.
-- Validate them now so a malformed state value cannot fail after pruning.
if new_run_hold then
  for _, bucket in ipairs(function_hold.buckets) do
    local raw_capacity = redis.call('HGET', state, bucket.capacity)
    local capacity = raw_capacity and tonumber(raw_capacity) or nil
    if not capacity or capacity ~= bucket.limit then return 'CAPACITY_MISMATCH' end
    local raw_used = redis.call('HGET', state, bucket.usage)
    local used = 0
    if raw_used then
      used = parse_bounded_uint(raw_used, '2147483647')
      if not used then return 'CORRUPT_STATE' end
    end
  end
end

if remove_expired_holder then redis.call('HDEL', step_holds, plan.holder) end
for i, bucket in ipairs(plan.buckets) do
  local checked = bucket_preflight[i]
  for j = 1, checked.prune_count do
    local member = checked.expired[j]
    redis.call('ZREM', KEYS[4 + i], member)
    local expired_holder = string.match(member, '^(.-)|%d+$')
    if expired_holder then redis.call('HDEL', step_holds, expired_holder) end
  end
  local used = checked.used - checked.pruned_weight
  if checked.prune_count > 0 then
    if used == 0 then redis.call('HDEL', state, bucket.usage)
    else redis.call('HSET', state, bucket.usage, tostring(used)) end
    if checked.signal_generation then
      local generation_key = select(4, waiter_keys('STEP', i))
      local next_generation = redis.call('INCR', generation_key)
      redis.call('EXPIRE', generation_key, 60)
      if handoff then
        local waiters, _, _, _, _, pending, reservation, cursor = waiter_keys('STEP', i)
        if redis.call('ZCARD', waiters) > 0 then
          redis.call('SET', pending, tostring(next_generation), 'EX', 60)
        else
          redis.call('DEL', pending)
        end
        redis.call('DEL', reservation, cursor)
      end
      table.insert(pruned_buckets, i)
    end
  end
  local _, _, _, _, _, pending = waiter_keys('STEP', i)
  if handoff and redis.call('EXISTS', pending) == 1
      and not reservation_matches('STEP', i) then
    clear_waiters()
    local generation = register_waiter('STEP', i, bucket.usage)
    if not generation then return with_pruned_buckets('CORRUPT_STATE') end
    return with_pruned_buckets('LIMITED:STEP:' .. tostring(i) .. ':' .. tostring(generation))
  end
  if #checked.expired > prune_limit then
    clear_waiters()
    local generation = register_waiter('STEP', i, bucket.usage)
    if not generation then return with_pruned_buckets('CORRUPT_STATE') end
    return with_pruned_buckets('PRUNE_MORE:STEP:' .. tostring(i) .. ':' .. tostring(generation))
  end
  if used + bucket.weight > bucket.limit then
    clear_waiters()
    local generation = register_waiter('STEP', i, bucket.usage)
    if not generation then return with_pruned_buckets('CORRUPT_STATE') end
    return with_pruned_buckets('LIMITED:STEP:' .. tostring(i) .. ':' .. tostring(generation))
  end
end

if new_run_hold then
  local seen = {}
  for i, bucket in ipairs(function_hold.buckets) do
    if type(bucket) ~= 'table' or type(bucket.usage) ~= 'string'
        or type(bucket.capacity) ~= 'string' or type(bucket.limit) ~= 'number'
        or type(bucket.weight) ~= 'number' or bucket.limit < 1
        or bucket.limit > 2147483647 or bucket.weight < 1
        or bucket.weight > 2147483647 or bucket.limit ~= math.floor(bucket.limit)
        or bucket.weight ~= math.floor(bucket.weight) or seen[bucket.usage] then
      return with_pruned_buckets('INVALID_PLAN')
    end
    seen[bucket.usage] = true
    local capacity = tonumber(redis.call('HGET', state, bucket.capacity))
    local used = tonumber(redis.call('HGET', state, bucket.usage)) or 0
    if not capacity or capacity ~= bucket.limit then
      return with_pruned_buckets('CAPACITY_MISMATCH')
    end
    if used < 0 or used ~= math.floor(used) then
      return with_pruned_buckets('CORRUPT_STATE')
    end
    local _, _, _, _, _, pending = waiter_keys('FUNCTION', i)
    if handoff and redis.call('EXISTS', pending) == 1
        and not reservation_matches('FUNCTION', i) then
      clear_waiters()
      local generation = register_waiter('FUNCTION', i, bucket.usage)
      if not generation then return with_pruned_buckets('CORRUPT_STATE') end
      return with_pruned_buckets('LIMITED:FUNCTION:' .. tostring(i) .. ':' .. tostring(generation))
    end
    if used + bucket.weight > capacity then
      clear_waiters()
      local generation = register_waiter('FUNCTION', i, bucket.usage)
      if not generation then return with_pruned_buckets('CORRUPT_STATE') end
      return with_pruned_buckets('LIMITED:FUNCTION:' .. tostring(i) .. ':' .. tostring(generation))
    end
  end
end

local next_tat = nil
local throttle_retry_at = nil
if throttle_enabled then
  local period = throttle.period_ms
  local limit = math.max(throttle.limit, 1)
  local emission = period / limit
  local tat = old_throttle and tonumber(old_throttle) or now_ms
  if not tat then return with_pruned_buckets('CORRUPT_STATE') end
  local increment = emission
  local candidate = tat + increment
  if now_ms > tat then candidate = now_ms + increment end
  -- Go's constraintapi GCRA uses the configured burst directly. Limit is
  -- already represented by the emission interval, so do not fold it into
  -- this tolerance window a second time.
  local dvt = emission * (throttle.burst + 1)
  local diff = now_ms - (candidate - dvt)
  if diff < 0 then
    throttle_retry_at = math.floor((now_ms - diff) + 0.5)
  else
    next_tat = candidate
  end
end
if throttle_retry_at then
  clear_waiters()
  return with_pruned_buckets('THROTTLED:' .. tostring(throttle_retry_at))
end

-- All checks passed. The following writes are one Redis transaction.
clear_waiters()
if handoff then
  for _, requirement in ipairs(handoff_requirements) do
    local raw_reservation = redis.call('GET', requirement.reservation)
    if raw_reservation then
      local reservation_ok, held = pcall(cjson.decode, raw_reservation)
      if reservation_ok and type(held) == 'table' and held.version == 1
          and held.job_id == plan.job_id and held.run_id == plan.run_id
          and held.queue_generation == plan.generation_id and held.score == plan.queue_score then
        redis.call('DEL', requirement.reservation)
        if redis.call('ZCARD', requirement.waiters) > 0 then
          local generation = redis.call('GET', requirement.generation) or '0'
          redis.call('SET', requirement.pending, generation, 'EX', 60)
          redis.call('DEL', requirement.cursor)
        else
          redis.call('DEL', requirement.pending, requirement.cursor)
        end
      end
    end
  end
end
if new_run_hold then
  for _, bucket in ipairs(function_hold.buckets) do
    redis.call('HINCRBY', state, bucket.usage, bucket.weight)
  end
  redis.call('HSET', state, run_field, cjson.encode(function_hold))
end
local stored_buckets = {}
for i, bucket in ipairs(plan.buckets) do
  local member = plan.holder .. '|' .. tostring(bucket.weight)
  redis.call('ZADD', KEYS[4 + i], plan.lease_until_ms, member)
  redis.call('HINCRBY', state, bucket.usage, bucket.weight)
  table.insert(stored_buckets, {
    digest = bucket.digest,
    usage = bucket.usage,
    weight = bucket.weight,
  })
end
if #plan.buckets > 0 then
  redis.call('HSET', step_holds, plan.holder, cjson.encode({
    version = 1,
    run_id = plan.run_id,
    job_id = plan.job_id,
    lease_id = plan.lease_id,
    lease_until_ms = plan.lease_until_ms,
    buckets = stored_buckets,
  }))
end
if next_tat then
  local ttl_seconds = math.max(math.floor((next_tat - now_ms) / 1000), 1)
  redis.call('SET', throttle_key, tostring(next_tat), 'EX', ttl_seconds)
end
if throttle_enabled and (function_hold == cjson.null or function_hold == nil) then
  redis.call('HSET', state, start_field, start_binding)
end
return with_pruned_buckets('ADMITTED')
