-- Opt-in test protocol: reserve the released capacity for one eligible,
-- registered waiter. Each invocation inspects at most 31 priority entries;
-- the generation/offset cursor lets later invocations continue the scan.
local state = KEYS[1]
local terminal_receipts = KEYS[2]
local queue_items = KEYS[3]
local waiters = KEYS[4]
local priority = KEYS[5]
local metadata = KEYS[6]
local generation_key = KEYS[7]
local eligibility = KEYS[8]
local pending = KEYS[9]
local reservation = KEYS[10]
local cursor = KEYS[11]
local protocol_key = KEYS[12]
local protocol_type = redis.call('TYPE', protocol_key)
if type(protocol_type) == 'table' then protocol_type = protocol_type.ok end
local expected_protocol = ARGV[1]
if protocol_type ~= 'string'
    or type(expected_protocol) ~= 'string'
    or not string.match(expected_protocol, '^priority%-handoff:v1:[1-9]%d*$')
    or redis.call('GET', protocol_key) ~= expected_protocol then
  return cjson.encode({status = 'EPOCH_MISMATCH'})
end

local function key_has_type(key, expected_type)
  local actual_type = redis.call('TYPE', key)
  if type(actual_type) == 'table' then actual_type = actual_type.ok end
  return actual_type == 'none' or actual_type == expected_type
end

if not key_has_type(state, 'hash') or not key_has_type(terminal_receipts, 'hash')
    or not key_has_type(queue_items, 'hash') or not key_has_type(waiters, 'zset')
    or not key_has_type(priority, 'zset') or not key_has_type(metadata, 'hash')
    or not key_has_type(generation_key, 'string') or not key_has_type(eligibility, 'hash')
    or not key_has_type(pending, 'string') or not key_has_type(reservation, 'string')
    or not key_has_type(cursor, 'string') then
  return cjson.encode({status = 'CORRUPT'})
end

local function parse_uint(raw)
  if type(raw) ~= 'string' or (raw ~= '0' and not string.match(raw, '^[1-9]%d*$')) then
    return nil
  end
  local value = tonumber(raw)
  if not value or value < 0 or value > 9007199254740991 or value ~= math.floor(value) then
    return nil
  end
  return value
end

local pending_generation = redis.call('GET', pending)
if not pending_generation then return cjson.encode({status = 'NO_PENDING'}) end
local generation_raw = redis.call('GET', generation_key)
local generation = generation_raw and parse_uint(generation_raw) or nil
if not generation then
  redis.call('DEL', pending, reservation, cursor)
  return cjson.encode({status = 'DONE'})
end
if pending_generation ~= generation_raw then
  redis.call('DEL', reservation, cursor)
  pending_generation = generation_raw
  redis.call('SET', pending, pending_generation, 'EX', 60)
end

local function metadata_fields(raw)
  if type(raw) ~= 'string' then return nil end
  local run_id, queue_generation, capacity_generation =
      string.match(raw, '^([^|]+)|(%d+)|(%d+)$')
  if not run_id then return nil end
  queue_generation = tonumber(queue_generation)
  capacity_generation = tonumber(capacity_generation)
  if not queue_generation or queue_generation < 1 or queue_generation ~= math.floor(queue_generation)
      or not capacity_generation or capacity_generation < 0
      or capacity_generation ~= math.floor(capacity_generation) then
    return nil
  end
  return run_id, queue_generation, capacity_generation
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

local function same_identity(left, right)
  return type(left) == 'table' and type(right) == 'table'
      and left.job_id == right.job_id and left.run_id == right.run_id
      and left.queue_generation == right.queue_generation and left.score == right.score
      and requirements_equal(left.requirements, right.requirements)
end

local function requirements_fit(requirements, candidate)
  if type(requirements) ~= 'table' or #requirements < 1 or #requirements > 16 then
    return false
  end
  for _, requirement in ipairs(requirements) do
    if type(requirement) ~= 'table' or type(requirement.usage) ~= 'string'
        or type(requirement.limit) ~= 'number' or requirement.limit < 1
        or requirement.limit > 2147483647 or requirement.limit ~= math.floor(requirement.limit)
        or type(requirement.weight) ~= 'number' or requirement.weight < 0
        or requirement.weight > 2147483647 or requirement.weight ~= math.floor(requirement.weight)
        or type(requirement.capacity) ~= 'string'
        or type(requirement.waiters) ~= 'string' or type(requirement.priority) ~= 'string'
        or type(requirement.metadata) ~= 'string' or type(requirement.generation) ~= 'string'
        or type(requirement.eligibility) ~= 'string' or type(requirement.pending) ~= 'string'
        or type(requirement.reservation) ~= 'string' or type(requirement.cursor) ~= 'string' then
      return false
    end
    if not key_has_type(requirement.waiters, 'zset')
        or not key_has_type(requirement.priority, 'zset')
        or not key_has_type(requirement.metadata, 'hash')
        or not key_has_type(requirement.generation, 'string')
        or not key_has_type(requirement.eligibility, 'hash')
        or not key_has_type(requirement.pending, 'string')
        or not key_has_type(requirement.reservation, 'string')
        or not key_has_type(requirement.cursor, 'string') then
      return false
    end
    if requirement.capacity ~= '' then
      local configured = tonumber(redis.call('HGET', state, requirement.capacity))
      if not configured or configured ~= requirement.limit then return false end
    end
    local raw_used = redis.call('HGET', state, requirement.usage)
    local used = 0
    if raw_used then used = parse_uint(raw_used) end
    if not used or used + requirement.weight > requirement.limit then return false end
    local other_pending = redis.call('GET', requirement.pending)
    local other_reservation = redis.call('GET', requirement.reservation)
    if other_pending and requirement.pending ~= pending then
      if not other_reservation then return false end
      local decoded, held = pcall(cjson.decode, other_reservation)
      if not decoded or not same_identity(held, candidate) then return false end
    elseif not other_pending and other_reservation then
      return false
    end
  end
  return true
end

local function clear_reservation(raw)
  local decoded, held = pcall(cjson.decode, raw)
  if not decoded or type(held) ~= 'table' or type(held.requirements) ~= 'table' then
    redis.call('DEL', reservation, cursor)
    return
  end
  for _, requirement in ipairs(held.requirements) do
    if type(requirement) == 'table' and type(requirement.reservation) == 'string'
        and type(requirement.pending) == 'string' and type(requirement.waiters) == 'string'
        and type(requirement.generation) == 'string' and type(requirement.cursor) == 'string' then
      local current = redis.call('GET', requirement.reservation)
      local current_ok, current_hold = false, nil
      if current then current_ok, current_hold = pcall(cjson.decode, current) end
      if current_ok and same_identity(current_hold, held) then
        redis.call('DEL', requirement.reservation, requirement.cursor)
        if redis.call('ZCARD', requirement.waiters) > 0 then
          local current_generation = redis.call('GET', requirement.generation) or '0'
          redis.call('SET', requirement.pending, current_generation, 'EX', 60)
        else
          redis.call('DEL', requirement.pending, requirement.generation)
        end
      end
    end
  end
  redis.call('DEL', reservation, cursor)
end

local function registered_reservation(held)
  if type(held.requirements) ~= 'table' or #held.requirements < 1
      or #held.requirements > 16 then
    return false
  end
  for _, requirement in ipairs(held.requirements) do
    if type(requirement) == 'table' and type(requirement.waiters) == 'string'
        and type(requirement.priority) == 'string' and type(requirement.metadata) == 'string'
        and type(requirement.eligibility) == 'string' then
      local current_metadata = redis.call('HGET', requirement.metadata, held.job_id)
      local current_priority = redis.call('ZSCORE', requirement.priority, held.job_id)
      local current_waiter = redis.call('ZSCORE', requirement.waiters, held.job_id)
      local raw_eligibility = redis.call('HGET', requirement.eligibility, held.job_id)
      local eligibility_ok, sidecar = false, nil
      if raw_eligibility then eligibility_ok, sidecar = pcall(cjson.decode, raw_eligibility) end
      if current_metadata == held.metadata and current_priority
          and tonumber(current_priority) == held.score and current_waiter
          and eligibility_ok and type(sidecar) == 'table' and sidecar.version == 1
          and requirements_equal(held.requirements, sidecar.requirements) then
        return true
      end
    end
  end
  return false
end

local function queue_matches(job_id, run_id, queue_generation)
  if redis.call('HEXISTS', terminal_receipts, run_id) == 1 then return false, false end
  local raw = redis.call('HGET', queue_items, job_id)
  if not raw then return false, false end
  local decoded, queued = pcall(cjson.decode, raw)
  if not decoded or type(queued) ~= 'table' or queued.id ~= job_id
      or type(queued.genID) ~= 'number' or queued.genID < 1
      or queued.genID ~= math.floor(queued.genID) or type(queued.data) ~= 'table'
      or type(queued.data.identifier) ~= 'table'
      or queued.data.identifier.runID ~= run_id then
    return false, false
  end
  local leased = type(queued.leaseID) == 'string' and queued.leaseID ~= ''
  if queued.genID == queue_generation then return true, not leased end
  if queued.genID + 1 == queue_generation and leased then return true, false end
  return false, false
end

local existing_raw = redis.call('GET', reservation)
if existing_raw then
  local decoded, held = pcall(cjson.decode, existing_raw)
  local valid = false
  local settled = false
  if decoded and type(held) == 'table' and type(held.job_id) == 'string'
      and type(held.run_id) == 'string' and type(held.queue_generation) == 'number'
      and type(held.score) == 'number' and type(held.metadata) == 'string' then
    local queue_ok
    queue_ok, settled = queue_matches(held.job_id, held.run_id, held.queue_generation)
    valid = held.version == 1
      and type(held.job_id) == 'string' and type(held.run_id) == 'string'
      and type(held.queue_generation) == 'number' and type(held.score) == 'number'
      and type(held.metadata) == 'string' and held.capacity_generation == generation
      and queue_ok and requirements_fit(held.requirements, held)
      and registered_reservation(held)
  end
  if valid then return cjson.encode({
    status = 'RESERVED', job_id = held.job_id, run_id = held.run_id,
    queue_generation = held.queue_generation, score = held.score, settled = settled,
  }) end
  clear_reservation(existing_raw)
end

local offset = 0
local cursor_raw = redis.call('GET', cursor)
if cursor_raw then
  local cursor_generation, cursor_offset = string.match(cursor_raw, '^(%d+)|(%d+)$')
  if cursor_generation and tonumber(cursor_generation) == generation then
    offset = tonumber(cursor_offset) or 0
  else
    redis.call('DEL', cursor)
  end
end

local limit = 31
local entries = redis.call('ZRANGE', priority, offset, offset + limit - 1, 'WITHSCORES')
local page_len = #entries / 2
local removed = 0
for index = 1, #entries, 2 do
  local job_id = entries[index]
  local indexed_score = tonumber(entries[index + 1])
  local raw_metadata = redis.call('HGET', metadata, job_id)
  local raw_eligibility = redis.call('HGET', eligibility, job_id)
  local run_id, queue_generation, waiter_generation = metadata_fields(raw_metadata)
  local queued_ok, settled = false, false
  if run_id then queued_ok, settled = queue_matches(job_id, run_id, queue_generation) end
  if not raw_metadata or not raw_eligibility or not run_id or not queued_ok then
    redis.call('ZREM', waiters, job_id)
    redis.call('ZREM', priority, job_id)
    redis.call('HDEL', metadata, job_id)
    redis.call('HDEL', eligibility, job_id)
    removed = removed + 1
  elseif waiter_generation <= generation then
    local eligibility_ok, sidecar = pcall(cjson.decode, raw_eligibility)
    if not eligibility_ok or type(sidecar) ~= 'table' or sidecar.version ~= 1
        or type(sidecar.requirements) ~= 'table' then
      redis.call('ZREM', waiters, job_id)
      redis.call('ZREM', priority, job_id)
      redis.call('HDEL', metadata, job_id)
      redis.call('HDEL', eligibility, job_id)
      removed = removed + 1
    else
    local candidate = {
      version = 1,
      job_id = job_id,
      run_id = run_id,
      queue_generation = queue_generation,
      score = indexed_score,
      metadata = raw_metadata,
      requirements = sidecar.requirements,
    }
    if requirements_fit(candidate.requirements, candidate) then
      for _, requirement in ipairs(candidate.requirements) do
        local gate_generation_raw = redis.call('GET', requirement.generation)
        local gate_generation = gate_generation_raw and parse_uint(gate_generation_raw) or 0
        if not gate_generation then return cjson.encode({status = 'CORRUPT'}) end
        if not gate_generation_raw then
          redis.call('SET', requirement.generation, '0', 'EX', 60)
        end
        local gate_reservation = {
          version = 1,
          job_id = job_id,
          run_id = run_id,
          queue_generation = queue_generation,
          score = indexed_score,
          metadata = raw_metadata,
          capacity_generation = gate_generation,
          requirements = candidate.requirements,
        }
        redis.call('SET', requirement.pending, tostring(gate_generation), 'EX', 60)
        redis.call('SET', requirement.reservation, cjson.encode(gate_reservation), 'EX', 60)
        redis.call('DEL', requirement.cursor)
      end
      return cjson.encode({
        status = 'RESERVED', job_id = job_id, run_id = run_id,
        queue_generation = queue_generation, score = indexed_score, settled = settled,
      })
    end
    end
  end
end

if page_len < limit then
  redis.call('DEL', cursor)
  if redis.call('EXISTS', reservation) == 0 then redis.call('DEL', pending) end
  return cjson.encode({status = 'DONE'})
end
local next_offset = offset + page_len - removed
redis.call('SET', cursor, tostring(generation) .. '|' .. tostring(next_offset), 'EX', 60)
return cjson.encode({status = 'CONTINUE'})
