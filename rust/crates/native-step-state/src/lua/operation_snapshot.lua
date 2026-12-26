-- Selectively adapted Go lease/extendLease/requeue/updateMetadata effects.
-- All reads, decodes, arithmetic, encoding and index plans precede writes.
-- Script errors are possibly partial; the caller halts the shared queue.
local MAX=9007199254740991
local COUNTER=2147483647
local TIME_MAX=4102444800000
local alphabet='0123456789ABCDEFGHJKMNPQRSTVWXYZ'
local function reply(s) return {s} end
local function integer(n,min,max) return type(n)=='number' and n==n and n>=min and n<=max and math.floor(n)==n end
local function str(s,max) return type(s)=='string' and #s<=max end
local function hex(s,n) return str(s,n) and #s==n and s:match('^[a-f0-9]+$')~=nil end
local function uuid(s) return str(s,36) and #s==36 and s:sub(9,9)=='-' and s:sub(14,14)=='-' and s:sub(19,19)=='-' and s:sub(24,24)=='-' and hex(s:gsub('-',''),32) end
local function positive_uuid(s) return uuid(s) and s~='00000000-0000-0000-0000-000000000000' end
local function ulid(s)
  if not str(s,26) or #s~=26 or not s:match('^[0-7][0-9A-HJKMNP-TV-Z]+$') then return nil end
  local t=0
  for i=1,10 do local p=alphabet:find(s:sub(i,i),1,true); if not p then return nil end; t=t*32+p-1 end
  return t
end
local function decimal(n) return string.format('%.0f',n) end
local function number(s,min,max)
  if not str(s,16) or not s:match('^%d+$') then return nil end
  local n=tonumber(s)
  if not integer(n,min,max) or decimal(n)~=s then return nil end
  return n
end
-- Go's empty started-at field forms are equivalent; a nonempty value must be
-- the exact bounded decimal persisted by mark_started, never a rounded number.
local function started_ms(s)
  if not s or s=='' or s=='0' or s=='0.0' then return 0 end
  return number(s,315532800000,TIME_MAX)
end
local function decode(s,limit)
  if not str(s,limit or 262144) then return nil end
  local ok,v=pcall(cjson.decode,s)
  if ok and type(v)=='table' then return v end
  return nil
end
local function typed(k,t) local v=redis.call('TYPE',k).ok; return v=='none' or v==t end
local function same(a,b) return a.phase==b.phase and a.cur==b.cur and a.epoch==b.epoch and a.tok==b.tok and a.exp==b.exp and a.lease==b.lease end
local validstate,validresult,validreceipt=ol_state,ol_result,ol_receipt
local continue_catalog,continue_snapshot,continue_plan,continue_write,continue_matches
local retry_catalog,retry_snapshot,retry_plan,retry_write,retry_matches
local terminal_catalog,terminal_snapshot,terminal_plan,terminal_matches,terminal_record_matches
local finalizing_catalog,finalizing_snapshot,finalizing_record_matches,cleanup_plan,cleanup_write,cleanup_matches
local owned_dequeue_plan,owned_dequeue_write
-- Never allow cjson's 14-digit default to round a large native epoch.
local function resultjson(r)
  local s=r.state
  return '{"state":{"phase":'..cjson.encode(s.phase)..',"cur":'..cjson.encode(s.cur)..',"epoch":'..decimal(s.epoch)..',"tok":'..cjson.encode(s.tok)..',"exp":'..decimal(s.exp)..',"lease":'..cjson.encode(s.lease)..'},"item_sha1":'..cjson.encode(r.item_sha1)..',"generation":'..(r.generation==cjson.null and 'null' or decimal(r.generation))..',"started_at_ms":'..decimal(r.started_at_ms)..(r.result_version and ',\"result_version\":2,\"lineage\":'..cjson.encode(r.lineage) or '')..(r.continuation and ',\"continuation\":'..cjson.encode(r.continuation) or '')..(r.terminal and ',\"terminal\":'..cjson.encode(r.terminal) or '')..(r.cleanup and ',\"cleanup\":'..cjson.encode(r.cleanup) or '')..(r.finalizing_at_ms and ',\"finalizing_at_ms\":'..decimal(r.finalizing_at_ms) or '')..'}'
end

-- Shared bounded observation catalog. Positional arrays preserve exact stored
-- strings and absence (false), including empty/null JSON spelling inside bytes.
-- TIME and target op ID are deliberately outside reusable prestate equality.
local function bounded_hget(k,f,limit)
  if redis.call('HSTRLEN',k,f)>limit then return nil end
  return redis.call('HGET',k,f)
end
local function clock_ms()
  local t=redis.call('TIME')
  local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)
  if not integer(now,315532800000,TIME_MAX-30000) then return nil end
  return now
end
local function load_catalog()
  if (#KEYS~=13 and #KEYS~=23 and #KEYS~=31 and #KEYS~=37) or #ARGV~=3 or #ARGV[1]>180355072 or not hex(ARGV[2],64) then return nil end
  local ok,e=pcall(cjson.decode,ARGV[1])
  if not ok or type(e)~='table' or e.storage_version~=1 or not positive_uuid(e.operation_id) or not integer(e.send_deadline_ms,315532800000,TIME_MAX) or type(e.source)~='table' or type(e.semantic)~='table' then return nil end
  local s=e.source
  if type(s.authority)~='table' or s.authority.kind~='schedule' or not integer(s.authority.outbox_id,1,MAX) or not hex(s.source_sha256,64) or not hex(s.schedule_sha256,64) or not str(s.source_payload,1048576) then return nil end
  local source=decode(s.source_payload,1048576)
  if not source or (source.v~=1 and source.v~=2) or (source.v==1 and (#s.source_payload>131072 or #e.semantic.predecessor_lineage>2097152)) then return nil end
  local m=decode(e.semantic.mutation,e.kind=='terminal_intent' and 168820736 or ((e.kind=='finalize_cleanup' or e.kind=='continue') and 4194304 or 1048576))
  local lineage=decode(e.semantic.predecessor_lineage,4194304)
  if not source or not m or not lineage or not str(lineage.schedule_witness,2097152) then return nil end
  local ok,sw=pcall(cjson.decode,lineage.schedule_witness)
  if not ok or type(sw)~='table' or sw.v~=source.v or (sw.v==1 and #lineage.schedule_witness>524288) or sw.effect_format~=1 or sw.source_sha256~=s.source_sha256 or type(sw.metadata)~='table' or type(sw.queue_args)~='table' or not str(sw.queue_args[1],262144) or not str(sw.events,262144) then return nil end
  local id=source.identity
  if type(id)~='table' or not ulid(id.runId) or not positive_uuid(id.functionId) or not uuid(id.accountId) or not uuid(id.envId) or not uuid(id.appId) or type(sw.source)~='table' or type(sw.source.identity)~='table' then return nil end
  for _,f in ipairs({'runId','functionId','accountId','envId','appId'}) do if sw.source.identity[f]~=id[f] then return nil end end
  if e.kind~='claim' and e.kind~='renew' and e.kind~='scavenge' and e.kind~='mark_started' and e.kind~='continue' and e.kind~='retry' and e.kind~='terminal_intent' and e.kind~='finalize_cleanup' then return nil end
  local w={v=1,id=e.operation_id,kind=e.kind,identity=id,sched=s.schedule_sha256,source=s.source_sha256,expected=m.expected,raw=m.raw,item_id=m.item_id,item_kind=m.item_kind,next_token=m.next_token,entropy=m.entropy}
  if not validstate(w.expected) or not str(w.raw,262144) or not positive_uuid(w.next_token) or not str(w.entropy,16) or #w.entropy~=16 or not w.entropy:match('^[0-9A-HJKMNP-TV-Z]+$') or not str(w.item_id,13) or not w.item_id:match('^[a-z0-9]+$') or w.expected.cur~=w.item_id or (w.item_kind~='start' and w.item_kind~='edge' and w.item_kind~='edge-error') then return nil end
  if e.kind=='renew' or e.kind=='mark_started' or e.kind=='continue' or e.kind=='retry' or e.kind=='terminal_intent' or e.kind=='finalize_cleanup' then
    local owner=decode(e.semantic.expected_owner)
    if not owner or not same(owner,w.expected) or e.semantic.owner_expiry_ms~=w.expected.exp or e.send_deadline_ms>w.expected.exp then return nil end
  elseif e.semantic.expected_owner~=cjson.null or e.semantic.owner_expiry_ms~=cjson.null then return nil end
  if e.kind~='continue' and (e.semantic.saved_output~=cjson.null or e.semantic.prepared_successor~=cjson.null or m.continuation~=nil) then return nil end
  if e.kind=='retry' then w.retry=m.retry end
  if e.kind~='retry' and m.retry~=nil then return nil end
  if e.kind=='continue' then
    if w.expected.phase~='scheduled' then return nil end
    w.continuation=m.continuation
  end
  if e.kind=='terminal_intent' then
    if not terminal_catalog(e,m,w,sw) then return nil end
  elseif m.terminal~=nil then return nil end
  local run,fn,account=id.runId,id.functionId,id.accountId
  local expected={'{estate:'..run..'}:native:run:'..run,'{queue}:queue:item','{queue}:partition:item','{queue}:queue:sorted:'..fn,'{queue}:concurrency:sorted','{queue}:scavenger:'..fn..':sorted','{queue}:partition:sorted','{queue}:accounts:sorted','{queue}:accounts:'..account..':partition:sorted','{queue}:idx:run:'..run,'{queue}:queue:status:'..fn..':'..(w.item_kind=='start' and 'start' or 'in-progress'),'{queue}:queue:item:peek:'..w.item_id,'{estate:'..run..'}:metadata:'..run}
  if type(e.semantic.explicit_keys)~='table' or #e.semantic.explicit_keys~=#KEYS then return nil end
  for i=1,13 do if KEYS[i]~=expected[i] or KEYS[i]~=e.semantic.explicit_keys[i] then return nil end end
  if e.kind=='continue' then
    if not continue_catalog(e,w,sw,expected) then return nil end
  elseif e.kind=='retry' then
    if not retry_catalog(e,w) then return nil end
  elseif e.kind~='finalize_cleanup' and #KEYS~=13 then return nil end
  if not finalizing_catalog(e,m,w,sw) then return nil end
  return e,w,sw
end
local record_fields={'v','sched','source','run','fn','account','env','app','phase','cur','epoch','tok','exp','lease','last_op','events_sha1','item_sha1','metadata_sha1'}
local function permanent(w,sw)
  if redis.call('TYPE',KEYS[1]).ok~='hash' or redis.call('PEXPIRETIME',KEYS[1])~=-1 then return nil end
  local r={}
  for i,f in ipairs(record_fields) do r[i]=bounded_hget(KEYS[1],f,128); if r[i]==nil then return nil end end
  local id=w.identity
  if r[1]~='1' or r[2]~=w.sched or r[3]~=w.source or r[4]~=id.runId or r[5]~=id.functionId or r[6]~=id.accountId or r[7]~=id.envId or r[8]~=id.appId or r[16]~=redis.sha1hex(sw.events) or r[17]~=redis.sha1hex(sw.queue_args[1]) or r[18]~=redis.sha1hex(cjson.encode(sw.metadata)) then return nil end
  return r
end
local function live_state(r,sw)
  local epoch=number(r[11],0,MAX)
  local exp=number(r[13] or '0',0,TIME_MAX)
  local state={phase=r[9],cur=r[10],epoch=epoch,tok=r[12] or '',exp=exp,lease=r[14] or ''}
  if not validstate(state) then return nil end
  if not ol_record(KEYS[1],sw.item_id,state,r[15]) then return nil end
  return state
end
-- Per-item leases. Go queue Lease/ExtendLease/Requeue/Dequeue address one
-- item by its ID, so items of one run are leased independently. The record's
-- cur/epoch/tok/exp/lease belong to `cur`; any other item of the run (a step
-- of a parallel batch) keeps its own lease in field o:<item> while it is
-- leased or requeued. A free item (no field) is unowned at the record epoch.
local function slot_json(s,last)
  return '{"epoch":'..decimal(s.epoch)..',"tok":'..cjson.encode(s.tok)..',"exp":'..decimal(s.exp)..',"lease":'..cjson.encode(s.lease)..',"last":'..cjson.encode(last)..'}'
end
-- Returns the item's state, its mode ('main', 'slot' or 'free') and the ID of
-- the operation that last wrote it.
local function item_state(r,sw,itemid)
  local main=live_state(r,sw)
  if not main then return nil end
  if itemid==main.cur then return main,'main',(main.epoch>0 and r[15] or nil) end
  local free={phase=main.phase,cur=itemid,epoch=main.epoch,tok='',exp=0,lease=''}
  -- An ended run holds no item leases; late operations of its items are stale.
  if main.phase~='scheduled' then return free,'free',nil end
  local raw=bounded_hget(KEYS[1],'o:'..itemid,1024)
  if raw==nil then return nil end
  if raw==false then return free,'free',nil end
  local s=decode(raw,1024)
  if not s or not ol_fields(s,{epoch=true,tok=true,exp=true,lease=true,last=true}) or not integer(s.epoch,1,MAX) then return nil end
  local state={phase='scheduled',cur=itemid,epoch=s.epoch,tok=s.tok,exp=s.exp,lease=s.lease}
  if raw~=slot_json(state,s.last) or not ol_record(KEYS[1],sw.item_id,state,s.last) then return nil end
  return state,'slot',s.last
end
-- The ID of the operation that last wrote this item's state.
local function last_id(w,r)
  if w.item_id==r[10] or r[9]~='scheduled' then return r[15] or '' end
  local raw=bounded_hget(KEYS[1],'o:'..w.item_id,1024)
  if raw==nil then return nil end
  if raw==false then return '' end
  local s=decode(raw,1024)
  if not s or type(s.last)~='string' then return nil end
  return s.last
end
local function snapshot(w)
  local types={'hash','hash','hash','zset','zset','zset','zset','zset','zset','zset','zset','string','hash'}
  local kt={}
  for i=1,13 do
    local t=redis.call('TYPE',KEYS[i]).ok
    if t~='none' and t~=types[i] then return nil end
    local expiry=redis.call('PEXPIRETIME',KEYS[i])
    if i~=12 and expiry~=-1 and expiry~=-2 then return nil end
    kt[i]={t,decimal(expiry)}
  end
  local r={}
  for i,f in ipairs(record_fields) do r[i]=bounded_hget(KEYS[1],f,128); if r[i]==nil then return nil end end
  local lastid=last_id(w,r)
  if not lastid then return nil end
  local last=bounded_hget(KEYS[1],'op:'..lastid,65536)
  local raw=bounded_hget(KEYS[2],w.item_id,262144)
  local partition=bounded_hget(KEYS[3],w.identity.functionId,65536)
  if last==nil or raw==nil or partition==nil then return nil end
  local md={}
  for i,f in ipairs({'id','sat','rv','die','hasAI'}) do
    md[i]=bounded_hget(KEYS[13],f,i==1 and 262144 or 128)
    if md[i]==nil then return nil end
  end
  local memberships={}
  for _,pair in ipairs({{4,w.item_id},{5,w.identity.functionId},{6,w.item_id},{7,w.identity.functionId},{8,w.identity.accountId},{9,w.identity.functionId},{10,w.item_id},{11,w.item_id}}) do
    memberships[#memberships+1]=redis.call('ZSCORE',KEYS[pair[1]],pair[2])
  end
  local heads={}
  for i,k in ipairs({4,6,9}) do
    local rows=redis.call('ZRANGE',KEYS[k],0,1,'WITHSCORES')
    for j=1,#rows,2 do if #rows[j]>128 or #rows[j+1]>128 then return nil end end
    -- Empty Redis arrays encode as {} in cjson. Always wrap with a count so
    -- decoding never has to guess between absence, object and empty list.
    heads[i]={#rows,rows}
  end
  local peek=false
  if kt[12][1]=='string' then
    if redis.call('STRLEN',KEYS[12])>65536 then return nil end
    peek=redis.call('GET',KEYS[12])
  end
  local s={1,kt,r,last,raw,partition,md,memberships,decimal(redis.call('ZCARD',KEYS[10])),heads,peek}
  if w.kind=='continue' then
    local extension,extra_types=continue_snapshot(w)
    if not extension then return nil end
    s[1]=w.continuation.v==3 and 7 or 2; s[12]=extension
    for _,t in ipairs(extra_types) do kt[#kt+1]=t end
  end
  if w.kind=='retry' then
    local extension,extra_types=retry_snapshot(w)
    if not extension then return nil end
    s[1]=6; s[12]=extension
    for _,t in ipairs(extra_types) do kt[#kt+1]=t end
  end
  if w.kind=='terminal_intent' then
    local extension=terminal_snapshot(w)
    if not extension then return nil end
    s[1]=3; s[12]=extension
  end
  if w.finalizing then
    local extension,types=finalizing_snapshot(w)
    if not extension then return nil end
    s[1]=w.kind=='finalize_cleanup' and 5 or 4;s[12]=extension
    if types then for _,t in ipairs(types) do kt[#kt+1]=t end end
  end
  local encoded=cjson.encode(s)
  if #encoded>(w.finalizing and 77594624 or (w.kind=='continue' and 10485760 or 1048576)) then return nil end
  return encoded
end

-- Validate historical outputs against immutable operation inputs. This adds no
-- receipt fields/kinds and never compares them to later mutable item state.
local function operation_result_matches(e,w,result)
  if w.kind=='terminal_intent' then return terminal_matches(e,w,result) end
  if w.kind=='finalize_cleanup' then return cleanup_matches(e,w,result) end
  if w.finalizing then
    if not result.terminal then return false end
    for _,f in ipairs({'v','sha256','sha1','finished_at_ms'}) do if result.terminal[f]~=w.finalizing[f] then return false end end
  elseif result.terminal~=nil then return false end
  if result.cleanup~=nil then return false end
  if w.kind=='continue' then return continue_matches(e,w,result) end
  if w.kind=='retry' then
    local l=decode(e.semantic.predecessor_lineage,4194304)
    local witness=l and decode(l.schedule_witness,2097152)
    if not witness or (witness.v~=1 and witness.v~=2) or (witness.v==1 and (#l.schedule_witness>524288 or #e.semantic.predecessor_lineage>2097152)) then return false end
    return retry_matches(e,w,witness,result)
  end
  local p=decode(e.prestate,w.finalizing and 77594624 or (w.kind=='continue' and 10485760 or 1048576))
  local original=decode(w.raw)
  if not p or type(p[7])~='table' or not original or not integer(original.genID,1,COUNTER) or not validresult(result) then return false end
  local started=started_ms(p[7][2])
  if started==nil then return false end
  local generation=original.genID+(w.kind=='scavenge' and 1 or 0)
  if result.generation~=generation then return false end
  -- mark_started never rewrites item bytes, including before later renewal.
  if w.kind=='mark_started' and result.item_sha1~=redis.sha1hex(w.raw) then return false end
  -- Match the writer's integral TIME profile and strict send fence. Only
  -- owner-bound operations retain an issuance lower bound. Reloaded claim
  -- deadlines need not be scan TIME + 30s; scan TIME is absent from the envelope.
  local function possible_time(now,owned)
    return integer(now,315532800000,TIME_MAX-30000) and now<e.send_deadline_ms and (not owned or now>=w.expected.exp-30000)
  end
  if w.kind=='mark_started' and started==0 then
    if not possible_time(result.started_at_ms,true) then return false end
  elseif result.started_at_ms~=started then return false end
  local state=result.state
  if w.finalizing then
    if type(p[8])~='table' or #p[8]~=8 then return false end
    if w.kind=='claim' then
      if w.expected.exp~=0 or not ol_absent(original.leaseID) or p[8][3]~=false or not p[8][1] then return false end
    elseif w.expected.exp==0 or original.leaseID~=w.expected.lease or p[8][1]~=false or tonumber(p[8][3])~=w.expected.exp then return false end
    if w.kind=='claim' or w.kind=='renew' then
      local now=state.exp-30000
      if w.kind=='claim' and (not original.pt or original.pt==0 or original.pt>=now) then original.pt=now end
      original.leaseID=state.lease
    elseif w.kind=='scavenge' then
      original.leaseID=nil;original.genID=original.genID+1;original.sc=(original.sc or 0)+1
      -- Scavenge pins its server TIME in all three item timestamps. The result
      -- retains that actual time explicitly for historical hash reconstruction.
      local now=result.finalizing_at_ms
      if not integer(now,315532800000,TIME_MAX-30000) or now< w.expected.exp or now>=e.send_deadline_ms then return false end
      original.at=now;original.wt=now;original.eat=now;original.pt=nil;original.rf=nil;original.rat=nil
    end
    if redis.sha1hex(cjson.encode(original))~=result.item_sha1 then return false end
  end
  if state.cur~=w.item_id or state.phase~=w.expected.phase then return false end
  -- The first claim of a free item (a step of a parallel batch) starts its
  -- lineage from this operation; it has no previous receipt of its own.
  if w.kind=='claim' and w.expected.epoch>0 and p[4]==false then
    local current=result.lineage and result.lineage.current
    if not current or current==cjson.null or current.id~=w.item_id or current.provenance~=w.id then return false end
  end
  if w.kind=='claim' then
    -- Claim admits by the ready score alone (as Go Lease does).
    local now=state.exp-30000
    local ready=type(p[8])=='table' and tonumber(p[8][1])
    return possible_time(now,false) and integer(original.at,1,TIME_MAX) and integer(original.wt,1,TIME_MAX) and integer(ready,1,MAX) and now>=ready and state.epoch==w.expected.epoch+1 and state.tok==w.next_token and state.lease:sub(11)==w.entropy
  end
  if w.kind=='renew' then return possible_time(state.exp-30000,true) and state.epoch==w.expected.epoch and state.tok==w.next_token and state.lease:sub(11)==w.entropy end
  if w.kind=='scavenge' then return state.epoch==w.expected.epoch and state.exp==0 and state.tok=='' and state.lease=='' end
  return w.kind=='mark_started' and same(state,w.expected)
end
