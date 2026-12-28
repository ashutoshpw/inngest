-- Rust-owned r4 schedule transaction. Adapted admitted effects from
-- pkg/execution/state/redis_state/lua/new.lua and queue/enqueue.lua plus
-- includes/enqueue_to_partition.lua, update_pointer_score.lua,
-- update_account_queues.lua (repository source notices remain authoritative).
-- No GC in M2. EVAL is atomic visibility, NOT rollback on script failure.
-- All key reads, JSON decoding, limits and numeric preconditions precede writes.
local function reply(code) return {code} end
local function preflight() return reply('PREFLIGHT') end
local function integer(n, min, max)
  return type(n)=='number' and n==n and n>=min and n<=max and math.floor(n)==n
end
local function str(s, max) return type(s)=='string' and #s<=max end
local function uuid(s)
  if not str(s,36) or #s~=36 or s:sub(9,9)~='-' or s:sub(14,14)~='-' or s:sub(19,19)~='-' or s:sub(24,24)~='-' then return false end
  local compact=s:gsub('-','')
  return #compact==32 and compact:match('^[a-f0-9]+$')~=nil
end
local function ulid(s) return str(s,26) and #s==26 and s:match('^[0-7][0-9A-HJKMNP-TV-Z]+$')~=nil end
local function hex(s,n) return str(s,n) and #s==n and s:match('^[a-f0-9]+$')~=nil end
local function decode(s)
  if type(s)~='string' then return nil end
  local ok,v=pcall(cjson.decode,s)
  if ok and type(v)=='table' then return v end
  return nil
end
local function typed(k,t)
  local v=redis.call('TYPE',k).ok
  return v=='none' or v==t
end
local MAX=9007199254740991
-- Go dequeue writes earliest_ready_ms / 1000 without rounding. Existing
-- pointer scores may be fractional seconds; witness/new-item integers and
-- the existing finite positive range remain separate admission checks.
local function pointer_score(n)
  return type(n)=='number' and n==n and n>=1 and n<=math.floor(MAX/1000)
end

local COUNTER=2147483647
local TIME_MIN=315532800000
local TIME_MAX=4102444800000
-- The admitted QueuePartition is a bounded flat object. cjson loses numeric
-- token spelling and duplicate fields, unlike Go's sticky int64 decode errors.
-- Scan original bytes before conversion; decode string tokens so escaped keys
-- cannot hide duplicates. Nested/unknown profiles deliberately fail closed.
local function partition_decode(raw)
  if not str(raw,65536) then return nil end
  local pos,n=1,#raw
  local function ws()
    while pos<=n and raw:sub(pos,pos):match('[ \t\r\n]') do pos=pos+1 end
  end
  local function quoted()
    if raw:sub(pos,pos)~='"' then return nil end
    local first=pos
    pos=pos+1
    while pos<=n do
      local b=raw:byte(pos)
      if b==34 then
        pos=pos+1
        local ok,v=pcall(cjson.decode,raw:sub(first,pos-1))
        if ok and type(v)=='string' then return v end
        return nil
      elseif b<32 then return nil
      elseif b==92 then
        local esc=raw:sub(pos+1,pos+1)
        if esc=='u' then
          if not raw:sub(pos+2,pos+5):match('^%x%x%x%x$') then return nil end
          pos=pos+6
        elseif esc~='' and ('"\\/bfnrt'):find(esc,1,true) then pos=pos+2
        else return nil end
      else pos=pos+1 end
    end
    return nil
  end
  ws()
  if raw:sub(pos,pos)~='{' then return nil end
  pos=pos+1
  ws()
  local p,seen,count={},{},0
  if raw:sub(pos,pos)~='}' then
    while true do
      local key=quoted()
      if not key or seen[key] then return nil end
      if key~='id' and key~='wid' and key~='aID' and key~='wsID' and key~='queue' and key~='leaseID' and key~='last' and key~='forceAtMS' then return nil end
      seen[key]=true
      count=count+1
      if count>8 then return nil end
      ws()
      if raw:sub(pos,pos)~=':' then return nil end
      pos=pos+1
      ws()
      local value
      if raw:sub(pos,pos)=='"' then value=quoted()
      elseif raw:sub(pos,pos+3)=='null' then value=cjson.null; pos=pos+4
      else
        local first=pos
        while pos<=n and not raw:sub(pos,pos):match('[,} \t\r\n]') do pos=pos+1 end
        local token=raw:sub(first,pos-1)
        if not token:match('^-?%d+$') then return nil end
        local magnitude=token:gsub('^-','')
        if (#magnitude>1 and magnitude:sub(1,1)=='0') or #magnitude>16 or (#magnitude==16 and magnitude>'9007199254740991') then return nil end
        -- Only these Go fields have numeric tokens in the admitted profile.
        if key~='last' and key~='forceAtMS' then return nil end
        value=tonumber(token)
      end
      if value==nil then return nil end
      p[key]=value
      ws()
      local delimiter=raw:sub(pos,pos)
      if delimiter=='}' then break end
      if delimiter~=',' then return nil end
      pos=pos+1
      ws()
    end
  end
  pos=pos+1
  ws()
  if pos~=n+1 then return nil end
  return p
end
if #KEYS~=33 or #ARGV~=4 or #ARGV[1]>2097152 or not hex(ARGV[2],64) or not uuid(ARGV[3]) then return preflight() end
local deadline=tonumber(ARGV[4])
if not integer(deadline,1,MAX) then return preflight() end
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
-- A sent command delayed in the socket/server cannot use an expired claim.
if now>=deadline then return reply('STALE') end
if deadline>now+30000 then return preflight() end
local w=decode(ARGV[1])
if not w or (w.v~=1 and w.v~=2) or w.effect_format~=1 or (w.v==1 and #ARGV[1]>524288) or not hex(w.source_sha256,64) then return preflight() end
local s=w.source
if type(s)~='table' or s.v~=w.v or type(s.identity)~='table' or type(s['function'])~='table' then return preflight() end
local event=s.v==1 and s.event or (str(s.event_json,262144) and decode(s.event_json))
if type(event)~='table' then return preflight() end
local id=s.identity
local run=id.runId
local fn=id.functionId
local account=id.accountId
local env=id.envId
local app=id.appId
if not str(run,26) or #run~=26 or not run:match('^[0-7][0-9A-HJKMNP-TV-Z]+$') or not uuid(fn) or not uuid(account) or not uuid(env) or not uuid(app) then return preflight() end
local pf=s['function'].priority_factor or 0
if not integer(pf,-43200,43200) then return preflight() end
if not integer(s['function'].version,1,COUNTER) or not integer(s.scheduled_at_ms,1,MAX) or not integer(event.ts,TIME_MIN,TIME_MAX) then return preflight() end
if not str(s.internal_event_id,26) or #s.internal_event_id~=26 or not str(event.id,65536) or #event.id==0 then return preflight() end
local g=w.generated
if type(g)~='table' or not uuid(g.group) or not hex(g.run_span,16) or not hex(g.discovery_span,16) or not hex(g.trace,32) or not integer(g.prepared_at_ms,1,MAX) then return preflight() end
if not str(w.item_id,13) or not w.item_id:match('^[0-9a-z]+$') or not str(w.idempotency_key,27) or not str(w.job_id,64) or w.job_id~=fn..':'..w.idempotency_key then return preflight() end
local itemid=w.item_id
local tag='{estate:'..run..'}'
local expected={tag..':native:run:'..run, tag..':bulk-events:'..fn..':'..run, tag..':actions:'..fn..':'..run, tag..':metadata:'..run, tag..':stack:'..run, tag..':inputs:'..fn..':'..run, tag..':pending:'..fn..':'..run,tag..':events:'..fn..':'..run,tag..':defers-meta:'..fn..':'..run,tag..':defers-input:'..fn..':'..run,tag..':defers-control-meta:'..fn..':'..run}
local statetypes={'hash','string','hash','hash','list','hash','set','list','hash','hash','hash'}
local qexpected={'{queue}:queue:item','{queue}:partition:item','{queue}:partition:sorted','{queue}:accounts:sorted','{queue}:accounts:'..account..':partition:sorted','{queue}:queue:seen:'..itemid,'{queue}:queue:sorted:'..fn,'{queue}:backlog:sorted:-','{queue}:backlogs','{queue}:shadow:sorted','{queue}:shadow:sorted:','{queue}:shadows','{queue}:accounts:shadows:sorted','{queue}:accounts:'..account..':shadows:sorted','{queue}:backlog:sorted:-','{queue}:normalize:-','{queue}:normalize:accounts:'..account..':sorted','{queue}:normalize:sorted','{queue}:singleton-run:'..run,'{queue}:singleton:-','{queue}:idx:run:'..run,'{queue}:queue:status:'..fn..':start'}
local qtypes={'hash','hash','zset','zset','zset','string','zset','zset','hash','zset','zset','hash','zset','zset','zset','zset','zset','zset','string','string','zset','zset'}
if type(w.keys)~='table' or #w.keys~=11 or type(w.key_types)~='table' or #w.key_types~=11 or type(w.queue_keys)~='table' or #w.queue_keys~=22 or type(w.queue_key_types)~='table' or #w.queue_key_types~=22 then return preflight() end
for i=1,11 do
  if KEYS[i]~=expected[i] or w.keys[i]~=expected[i] or w.key_types[i]~=statetypes[i] then return preflight() end
end
for i=1,22 do if KEYS[11+i]~=qexpected[i] or w.queue_keys[i]~=qexpected[i] or w.queue_key_types[i]~=qtypes[i] then return preflight() end end
local function q(i) return KEYS[11+i] end
if not typed(KEYS[1],'hash') then return reply('INVARIANT') end
local exists=redis.call('EXISTS',KEYS[1])==1
local receipt=nil
if exists then
  receipt=redis.call('HMGET',KEYS[1],'v','sched','phase','cur','source','run','fn','account','env','app','events_sha1','item_sha1','metadata_sha1','epoch','tok','exp','lease','last_op')
  if not hex(receipt[2],64) then return reply('INVARIANT') end
  if receipt[2]~=ARGV[2] then return reply('CONFLICT') end
end
-- Decode and fully validate BEFORE mutation (including existing partition JSON).
if not str(w.events,262144) then return preflight() end
local events=decode(w.events)
-- A batched run (source.batch) stores its first event and then the batch's others.
local batch=s.v==1 and s.batch or nil
local extra=0
if batch~=nil then
  if type(batch)~='table' or type(batch.events)~='table' then return preflight() end
  extra=#batch.events
end
if not events or #events~=1+extra or type(events[1])~='table' or events[1].id~=event.id or events[1].name~=event.name then return preflight() end
local source_event_ids={s.internal_event_id}
local source_event_id_seen={[s.internal_event_id]=true}
for i=1,extra do
  local entry=batch.events[i]
  if type(entry)~='table' or not ulid(entry.internal_event_id) or type(entry.event)~='table' then return preflight() end
  local other=entry.event
  if type(other)~='table' or type(events[i+1])~='table' or events[i+1].id~=other.id or events[i+1].name~=other.name then return preflight() end
  if not source_event_id_seen[entry.internal_event_id] then
    source_event_ids[#source_event_ids+1]=entry.internal_event_id
    source_event_id_seen[entry.internal_event_id]=true
  end
end
-- New witnesses carry every batch event ID. Older witnesses omit this marker
-- and must preserve their historical first-event-only queue identity.
local queue_event_ids={source_event_ids[1]}
if w.queue_event_ids~=nil then
  if type(w.queue_event_ids)~='table' or #w.queue_event_ids~=#source_event_ids then return preflight() end
  for i=1,#source_event_ids do
    if w.queue_event_ids[i]~=source_event_ids[i] then return preflight() end
  end
  queue_event_ids=w.queue_event_ids
end
local m=w.metadata
local names={'id','status','debugger','runType','version','rv','ctx','die','sid','sat','schat','hasAI','state_size','event_size','step_count','metadata_size'}
if type(m)~='table' then return preflight() end
local count=0
for k,v in pairs(m) do count=count+1; if count>16 or not str(v,65536) then return preflight() end end
if count~=16 then return preflight() end
for _,n in ipairs(names) do if type(m[n])~='string' then return preflight() end end
if m.status~='5' or m.debugger~='false' or m.runType~='' or m.version~='1' or m.rv~='-1' or m.die~='false' or m.sid~=g.run_span or m.sat~='0' or m.schat~=tostring(s.scheduled_at_ms) or m.hasAI~='false' or m.state_size~=tostring(#w.events) or m.event_size~=tostring(#w.events) or m.step_count~='0' or m.metadata_size~='0' then return preflight() end
local identifier=decode(m.id)
local ctx=decode(m.ctx)
local function same_event_ids(value)
  if type(value)~='table' or #value~=#queue_event_ids then return false end
  local count=0
  for key,_ in pairs(value) do
    if not integer(key,1,#queue_event_ids) then return false end
    count=count+1
  end
  if count~=#queue_event_ids then return false end
  for i=1,#queue_event_ids do if value[i]~=queue_event_ids[i] then return false end end
  return true
end
local function identity(v)
  return type(v)=='table' and v.runID==run and v.wID==fn and v.wv==s['function'].version and v.evtID==s.internal_event_id and same_event_ids(v.eventIDs) and v.aID==account and v.wsID==env and v.appID==app and v.pf==pf
end
if not identity(identifier) or identifier.key~=w.idempotency_key or not ctx then return preflight() end
local a=w.queue_args
if type(a)~='table' or #a~=14 then return preflight() end
for _,v in ipairs(a) do if not str(v,262144) then return preflight() end end
local item=decode(a[1])
local partition=partition_decode(a[6])
local score=tonumber(a[3])
local pointer=tonumber(a[4])
if not item or not partition or not integer(score,1,MAX) or not integer(pointer,1,math.floor(MAX/1000)) or not integer(tonumber(a[5]),1,MAX) or tonumber(a[5])~=g.prepared_at_ms or a[2]~=itemid or a[7]~=fn or a[8]~=account or a[9]~=run or a[10]~='0' or a[11]~='{"fv":0}' or a[12]~='{}' or a[13]~='' or a[14]~='' then return preflight() end
if item.id~=itemid or item.at~=s.scheduled_at_ms-pf*1000 or not integer(item.wt,1,MAX) or item.eat~=g.prepared_at_ms or item.wfID~=fn or item.wsID~=env or item.genID~=1 or type(item.data)~='table' then return preflight() end
local data=item.data
if not identity(data.identifier) or data.kind~='start' or data.atts~=0 or data.maxAtts~=21 or data.groupID~=g.group or data.wsID~=env or data.pf~=pf or type(data.payload)~='table' or type(data.payload.edge)~='table' or data.payload.edge.incoming~='$trigger' or data.payload.edge.outgoing~='' then return preflight() end
-- Admit only the function-partition profile, with every Go QueuePartition
-- field checked. Null optional pointers are legitimate; system queues are not.
-- Signed millisecond fields are bounded to Lua's exact integer range rather
-- than silently accepting a rounded Go int64. Unknown profiles fail preflight.
local function partition_valid(p)
  if not p or p.id~=fn or p.wid~=fn or p.aID~=account then return false end
  for k,_ in pairs(p) do
    if k~='id' and k~='wid' and k~='aID' and k~='wsID' and k~='queue' and k~='leaseID' and k~='last' and k~='forceAtMS' then return false end
  end
  local function optional(v) return v==nil or v==cjson.null end
  return (optional(p.wsID) or p.wsID==env)
    and (optional(p.queue) or p.queue=='')
    and (optional(p.leaseID) or ulid(p.leaseID))
    and (optional(p.last) or integer(p.last,-MAX,MAX))
    and (optional(p.forceAtMS) or integer(p.forceAtMS,-MAX,MAX))
end
if not partition_valid(partition) or partition.last~=0 or partition.forceAtMS~=0 then return preflight() end
local events_sha1=redis.sha1hex(w.events)
local item_sha1=redis.sha1hex(a[1])
local metadata_sha1=redis.sha1hex(cjson.encode(m))
if exists then
  local phase=receipt[3]
  if receipt[1]~='1' or receipt[5]~=w.source_sha256 or receipt[6]~=run or receipt[7]~=fn or receipt[8]~=account or receipt[9]~=env or receipt[10]~=app or receipt[11]~=events_sha1 or receipt[12]~=item_sha1 or receipt[13]~=metadata_sha1 then return reply('INVARIANT') end
  local epoch=tonumber(receipt[14])
  if not integer(epoch,0,MAX) or receipt[14]~=string.format('%.0f',epoch) then return reply('INVARIANT') end
  local function empty(v) return v==false or v=='' end
  if epoch==0 and (not empty(receipt[15]) or (not empty(receipt[16]) and receipt[16]~='0') or not empty(receipt[17]) or not empty(receipt[18])) then return reply('INVARIANT') end
  if phase=='skipped' then
    if epoch~=0 or receipt[4]~='' then return reply('INVARIANT') end
  elseif epoch==0 and (phase=='finished' or phase=='finalizing') then
    if receipt[4]~=itemid or (receipt[15] and receipt[15]~='') or (receipt[16] and receipt[16]~='0') or (receipt[17] and receipt[17]~='') or (receipt[18] and receipt[18]~='') then return reply('INVARIANT') end
  else
    local exp=epoch==0 and 0 or tonumber(receipt[16] or '0')
    if not integer(exp,0,TIME_MAX) or (epoch>0 and receipt[16] and receipt[16]~=string.format('%.0f',exp)) then return reply('INVARIANT') end
    local state={phase=phase,cur=receipt[4],epoch=epoch,tok=receipt[15] or '',exp=exp,lease=receipt[17] or ''}
    if not ol_record(KEYS[1],itemid,state,receipt[18]) then return reply('INVARIANT') end
  end
  return {'ALREADY',phase}
end
-- Foreign state has no native ownership: never change it, regardless of type.
for i=2,11 do if redis.call('EXISTS',KEYS[i])==1 then return reply('FOREIGN') end end
for i=1,22 do if not typed(q(i),qtypes[i]) then return preflight() end end
local prior=redis.call('HGET',q(2),fn)
local force=0
if prior then
  if #prior>65536 then return preflight() end
  local p=partition_decode(prior)
  if not partition_valid(p) then return preflight() end
  if type(p.forceAtMS)=='number' then force=p.forceAtMS end
end
-- All existing scores read by admitted pointer maintenance must be finite and
-- in range before any HSET/SET/ZADD. Heads are bounded LIMIT 0 1 reads.
local global=redis.call('ZSCORE',q(3),fn)
if global and not pointer_score(tonumber(global)) then return preflight() end
local head=redis.call('ZRANGE',q(5),0,0,'WITHSCORES')
if head[2] and not pointer_score(tonumber(head[2])) then return preflight() end

local duplicate=redis.call('HEXISTS',q(1),itemid)==1 or redis.call('EXISTS',q(6))==1
-- First mutation. Everything below uses only validated types, bytes and ranges.
local function record(phase,cur)
  redis.call('HSET',KEYS[1],'v','1','sched',ARGV[2],'phase',phase,'cur',cur,'epoch','0','source',w.source_sha256,'run',run,'fn',fn,'account',account,'env',env,'app',app,'events_sha1',events_sha1,'item_sha1',item_sha1,'metadata_sha1',metadata_sha1)
end
if duplicate then record('skipped',''); return reply('DUPLICATE_ITEM') end
for _,n in ipairs(names) do redis.call('HSET',KEYS[4],n,m[n]) end
redis.call('SET',KEYS[2],w.events)
redis.call('HSET',q(1),itemid,a[1])
redis.call('ZADD',q(7),score,itemid)
redis.call('HSETNX',q(2),fn,a[6])
-- Go pointer/account contract: seconds for pointers; milliseconds for items.
-- Use server time only for the mutable forceAtMS gate, not witness FIFO bytes.
if (not global or tonumber(global)>pointer) and now>force then
  redis.call('ZADD',q(3),pointer,fn)
  redis.call('ZADD',q(5),pointer,fn)
  local earliest=redis.call('ZRANGE',q(5),0,0,'WITHSCORES')
  redis.call('ZADD',q(4),tonumber(earliest[2]),account)
end
redis.call('ZADD',q(21),score,itemid)
redis.call('ZADD',q(22),score,itemid)
record('scheduled',itemid)
return reply('APPLIED')
