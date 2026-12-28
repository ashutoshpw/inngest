-- Continue v2/capture2 ordinary, v3/capture7 error and v4/capture2 parallel
-- plan Go-effect planning.
-- Output is an opaque UTF-8 JSON string: never decode or rewrite its tokens.
local MAX_PARALLEL_STEPS=1000
local function plan_catalog(c)
  if c.v~=4 then return c.plan==nil end
  if type(c.plan)~='table' or #c.plan<1 or #c.plan>MAX_PARALLEL_STEPS or c.generated.run_at_ms~=nil or c.generated.hold_until_ms~=nil then return false end
  local seen,count={},0
  for _,_ in pairs(c.plan) do count=count+1 end
  if count~=#c.plan then return false end
  for _,p in ipairs(c.plan) do
    if type(p)~='table' or not str(p.opcode_id,1024) or #p.opcode_id==0 or seen[p.opcode_id] or (p.kind~='run' and p.kind~='sleep' and p.kind~='wait') or (p.kind=='run')~=(p.at_ms==nil) or (p.at_ms~=nil and not integer(p.at_ms,c.generated.prepared_at_ms,TIME_MAX)) or not ol_itemid(p.successor_id) or seen[p.successor_id] or type(p.successor_args)~='table' or #p.successor_args~=14 or p.successor_args[2]~=p.successor_id or not str(p.successor_args[1],262144) then return false end
    seen[p.opcode_id]=true; seen[p.successor_id]=true
  end
  local first=c.plan[1]
  return first.opcode_id==c.opcode_id and first.successor_id==c.successor_id and first.successor_args[1]==c.successor_args[1]
end
local md_fields={'id','status','debugger','runType','version','rv','ctx','die','sid','sat','schat','hasAI','state_size','event_size','step_count','metadata_size'}
continue_catalog=function(e,w,sw,base)
  local c=w.continuation
  if #KEYS~=31 or type(c)~='table' or (c.v~=2 and c.v~=3 and c.v~=4) or not str(c.opcode_id,1024) or #c.opcode_id==0 or not integer(c.negotiated_rv,-1,COUNTER) or not integer(c.metadata_delta,-MAX,MAX) or not str(e.semantic.saved_output,4194304) or not str(e.semantic.prepared_successor,262144) or type(c.generated)~='table' or not positive_uuid(c.generated.group) or not hex(c.generated.span,16) or not hex(c.generated.trace,32) or c.generated.trace~=sw.generated.trace or not integer(c.generated.prepared_at_ms,315532800000,TIME_MAX) or c.generated.prepared_at_ms>=e.send_deadline_ms or (c.generated.run_at_ms~=nil and not integer(c.generated.run_at_ms,c.generated.prepared_at_ms,TIME_MAX)) or (c.generated.hold_until_ms~=nil and (c.generated.run_at_ms~=nil or not integer(c.generated.hold_until_ms,c.generated.prepared_at_ms,TIME_MAX))) or not ol_itemid(c.successor_id) or type(c.successor_args)~='table' or #c.successor_args~=14 or type(c.successor_keys)~='table' or #c.successor_keys~=22 then return false end
  if c.successor_args[1]~=e.semantic.prepared_successor or c.successor_args[2]~=c.successor_id or not plan_catalog(c) then return false end
  local id=w.identity
  local run,fn,account=id.runId,id.functionId,id.accountId
  local tag='{estate:'..run..'}'
  local backlog='fn:'..fn..(w.item_kind=='start' and ':start' or '')
  local extra={tag..':actions:'..fn..':'..run,tag..':inputs:'..fn..':'..run,tag..':stack:'..run,tag..':pending:'..fn..':'..run,'{queue}:queue:seen:'..c.successor_id,'{queue}:queue:item:peek:'..c.successor_id,'{queue}:queue:seen:'..w.item_id,'{queue}:queue:status:'..fn..':in-progress','{queue}:shadows','{queue}:backlogs','{queue}:backlog:sorted:'..backlog,'{queue}:shadow:sorted:'..fn,'{queue}:shadow:sorted','{queue}:accounts:shadows:sorted','{queue}:accounts:'..account..':shadows:sorted','{queue}:normalize:partition:'..fn..':sorted','{queue}:singleton-run:'..run,'{queue}:backlog:sorted:fn:'..fn}
  for i,k in ipairs(extra) do if KEYS[13+i]~=k or e.semantic.explicit_keys[13+i]~=k then return false end end
  return true
end
continue_snapshot=function(w)
  local expected={'hash','hash','list','set','string','string','string','zset','hash','hash','zset','zset','zset','zset','zset','zset','string','zset'}
  local types={}
  local refusal=false
  for j,t in ipairs(expected) do
    local i=13+j
    local actual=redis.call('TYPE',KEYS[i]).ok
    local expiry=redis.call('PEXPIRETIME',KEYS[i])
    types[j]={actual,decimal(expiry)}
    if actual~='none' and actual~=t then refusal='unsupported_key_type' end
    if i~=18 and i~=19 and i~=20 and expiry~=-1 and expiry~=-2 then refusal='unsupported_key_expiry' end
  end
  local function hget(i,f,max)
    if types[i-13][1]~='hash' and types[i-13][1]~='none' then return false end
    local v=bounded_hget(KEYS[i],f,max)
    if v==nil then refusal='capture_bound'; return false end
    return v
  end
  local function zscore(i,f)
    if types[i-13][1]~='zset' and types[i-13][1]~='none' then return false end
    return redis.call('ZSCORE',KEYS[i],f)
  end
  local function stringvalue(i)
    if types[i-13][1]~='string' then return false end
    if redis.call('STRLEN',KEYS[i])>65536 then refusal='capture_bound'; return false end
    return redis.call('GET',KEYS[i])
  end
  local md={}
  for i,f in ipairs(md_fields) do
    local v=bounded_hget(KEYS[13],f,(f=='id' or f=='ctx') and 262144 or 128)
    if v==nil then refusal='capture_bound'; v=false end
    md[i]=v
  end
  local c=w.continuation
  local successor=bounded_hget(KEYS[2],c.successor_id,262144)
  if successor==nil then refusal='capture_bound'; successor=false end
  local scard,target=0,0
  if types[4][1]=='set' then scard=redis.call('SCARD',KEYS[17]); target=redis.call('SISMEMBER',KEYS[17],c.opcode_id) end
  local stack=0
  if types[3][1]=='list' then stack=redis.call('LLEN',KEYS[16]) end
  local stack_rows={0,{}}
  if stack>10000 then refusal='stack_bound'
  elseif types[3][1]=='list' then
    -- LLEN bounds this to Go's absolute 10,000-step profile. Every admitted
    -- writer bounds opcode IDs to 1,024 bytes; reject foreign rows explicitly.
    local rows=redis.call('LRANGE',KEYS[16],0,9999)
    local oversized=false
    for _,row in ipairs(rows) do if #row>1024 then refusal='stack_bound'; oversized=true end end
    if oversized then rows={} end
    stack_rows={#rows,rows}
  end
  local members={}
  for _,i in ipairs({4,6,10}) do members[#members+1]=redis.call('ZSCORE',KEYS[i],c.successor_id) end
  members[#members+1]=zscore(21,c.successor_id)
  local runrows=redis.call('ZRANGE',KEYS[10],0,2,'WITHSCORES')
  for _,v in ipairs(runrows) do if #v>128 then refusal='capture_bound' end end
  local unsupported={
    hget(22,w.identity.functionId,65536),hget(23,'fn:'..w.identity.functionId..(w.item_kind=='start' and ':start' or ''),65536),
    zscore(24,w.item_id),zscore(25,'fn:'..w.identity.functionId..(w.item_kind=='start' and ':start' or '')),
    zscore(26,w.identity.functionId),zscore(27,w.identity.accountId),zscore(28,w.identity.functionId),
    zscore(29,'fn:'..w.identity.functionId..(w.item_kind=='start' and ':start' or '')),stringvalue(30),zscore(31,c.successor_id),
  }
  local function cardinality(i)
    local t=types[i-13][1]; if t~='none' and t~='zset' then return false end
    return decimal(redis.call('ZCARD',KEYS[i]))
  end
  local function field_length(i)
    local t=types[i-13][1]; if t~='none' and t~='hash' then return false end
    return decimal(redis.call('HSTRLEN',KEYS[i],c.opcode_id))
  end
  local e={v=w.continuation.v==3 and 7 or 2,md=md,metadata_fields=decimal(redis.call('HLEN',KEYS[13])),action=hget(14,c.opcode_id,4194304),action_len=field_length(14),input=hget(15,c.opcode_id,4194304),input_len=field_length(15),stack=decimal(stack),stack_rows=stack_rows,pending={decimal(scard),target==1},successor=successor,successor_members=members,run_members={#runrows,runrows},seen=stringvalue(18),peek=stringvalue(19),predecessor_seen=stringvalue(20),unsupported=unsupported,unsupported_counts={cardinality(24),cardinality(25),cardinality(29),cardinality(31)}}
  e.refusal=refusal
  if c.v==4 then
    -- A batch only ever creates new items; none may already be queued.
    e.planned_free=true
    for _,p in ipairs(c.plan) do
      if p.successor_id==w.item_id or redis.call('HEXISTS',KEYS[2],p.successor_id)~=0 then e.planned_free=false end
      for _,i in ipairs({4,6,10,21}) do
        local t=redis.call('TYPE',KEYS[i]).ok
        if t~='none' and (t~='zset' or redis.call('ZSCORE',KEYS[i],p.successor_id)) then e.planned_free=false end
      end
    end
  end
  return e,types
end
-- Strict structural tokens for encoder-owned queue work. Opaque checkpoint
-- tokens never take this path. Reject duplicate decoded keys and float int
-- coercions, while retaining the exact queue bytes when a duplicate is viable.
local function queue_lexical(raw)
  local stack={}
  local pos,n=1,#raw
  while pos<=n do
    local b=raw:sub(pos,pos)
    if b=='"' then
      local first=pos; pos=pos+1
      while pos<=n do
        local c=raw:sub(pos,pos)
        if c=='\\' then pos=pos+2 elseif c=='"' then pos=pos+1; break else pos=pos+1 end
      end
      local after=pos
      while raw:sub(after,after):match('[ \t\r\n]') and after<=n do after=after+1 end
      if raw:sub(after,after)==':' then
        local ok,key=pcall(cjson.decode,raw:sub(first,pos-1))
        local top=stack[#stack]
        if not ok or not top or top[key] then return false end
        top[key]=true
      end
    elseif b=='{' then stack[#stack+1]={}; pos=pos+1
    elseif b=='}' then if #stack==0 then return false end; stack[#stack]=nil; pos=pos+1
    elseif b:match('[%d%-]') then
      local first=pos
      while pos<=n and not raw:sub(pos,pos):match('[,}%] \t\r\n]') do pos=pos+1 end
      local token=raw:sub(first,pos-1)
      if not token:match('^-?%d+$') then return false end
      local mag=token:gsub('^-','')
      if (#mag>1 and mag:sub(1,1)=='0') or #mag>16 or (#mag==16 and mag>'9007199254740991') then return false end
    else pos=pos+1 end
  end
  return #stack==0
end
local function only(t,fields)
  if type(t)~='table' then return false end
  local count=0
  for k,_ in pairs(t) do count=count+1; if count>32 or not fields[k] then return false end end
  return true
end
local function same_event_ids(value,expected)
  if type(value)~='table' or type(expected)~='table' or #value~=#expected or #value<1 or #value>1000 then return false end
  local count,seen=0,{}
  for key,event_id in pairs(value) do
    if not integer(key,1,#expected) or not ulid(event_id) or seen[event_id] then return false end
    seen[event_id]=true; count=count+1
  end
  if count~=#expected then return false end
  for i=1,#expected do if value[i]~=expected[i] then return false end end
  return true
end
local function schedule_event_ids(witness)
  if type(witness)~='table' or type(witness.source)~='table' or not ulid(witness.source.internal_event_id) then return nil end
  local source_ids={witness.source.internal_event_id}
  local source_seen={[witness.source.internal_event_id]=true}
  local batch=witness.source.v==1 and witness.source.batch or nil
  if batch~=nil then
    if type(batch)~='table' or type(batch.events)~='table' or #batch.events>999 then return nil end
    for _,entry in ipairs(batch.events) do
      if type(entry)~='table' or not ulid(entry.internal_event_id) or type(entry.event)~='table' then return nil end
      if not source_seen[entry.internal_event_id] then
        source_ids[#source_ids+1]=entry.internal_event_id
        source_seen[entry.internal_event_id]=true
      end
    end
  end
  if witness.queue_event_ids==nil then return {source_ids[1]} end
  if not same_event_ids(witness.queue_event_ids,source_ids) then return nil end
  return witness.queue_event_ids
end
local function ordinary_item(raw,resolved_start,expected_event_ids)
  local item=decode(raw)
  if not item or not queue_lexical(raw) or not only(item,{id=true,at=true,wt=true,wfID=true,wsID=true,genID=true,data=true,eat=true,leaseID=true,pt=true,sc=true,jobID=true,rf=true,rat=true}) then return nil end
  local d=item.data
  if not only(d,{groupID=true,wsID=true,kind=true,identifier=true,atts=true,maxAtts=true,payload=true,metadata=true,pf=true}) then return nil end
  local i=d.identifier
  if not only(i,{runID=true,wID=true,wv=true,evtID=true,eventIDs=true,key=true,aID=true,wsID=true,appID=true,pf=true}) or not ulid(i.runID) or not positive_uuid(i.wID) or not uuid(i.aID) or not uuid(i.wsID) or not uuid(i.appID) or not integer(i.wv,1,COUNTER) or not ulid(i.evtID) or not same_event_ids(i.eventIDs,expected_event_ids) or i.evtID~=expected_event_ids[1] or (i.key~=nil and not str(i.key,65536)) or (i.pf~=nil and i.pf~=cjson.null and not integer(i.pf,-43200,43200)) then return nil end
  if not ol_itemid(item.id) or item.wfID~=i.wID or item.wsID~=i.wsID or d.wsID~=i.wsID or not positive_uuid(d.groupID) or not integer(item.genID,1,COUNTER) or not integer(item.at,1,TIME_MAX) or not integer(item.wt,1,TIME_MAX) or not integer(item.eat,1,TIME_MAX) or not integer(d.atts,0,COUNTER) or not integer(d.maxAtts,1,COUNTER) or (d.kind~='start' and d.kind~='edge' and d.kind~='edge-error') or (d.pf~=nil and not integer(d.pf,-43200,43200)) then return nil end
  for _,f in ipairs({'pt','rat'}) do if item[f]~=nil and not integer(item[f],0,TIME_MAX) then return nil end end
  if item.sc~=nil and not integer(item.sc,0,COUNTER) then return nil end
  if item.rf~=nil and not str(item.rf,256) then return nil end
  if item.jobID~=nil and not str(item.jobID,131072) then return nil end
  if not ol_absent(item.leaseID) and not ulid(item.leaseID) then return nil end
  if not only(d.payload,{edge=true}) or not only(d.payload.edge,{incoming=true,outgoing=true,gen=true}) then return nil end
  local edge=d.payload.edge
  if edge.gen~=nil and (not str(edge.gen,1024) or #edge.gen==0) then return nil end
  if not str(edge.incoming,65536) or #edge.incoming==0 or not str(edge.outgoing,65536) or (d.kind~='start' and #edge.outgoing==0) or (d.kind=='start' and not ((edge.incoming=='$trigger' and edge.outgoing=='') or (resolved_start and edge.incoming==resolved_start and edge.outgoing=='$trigger'))) then return nil end
  if d.metadata~=nil and (not only(d.metadata,{['user-otel-ctx']=true}) or (d.metadata['user-otel-ctx']~=nil and not str(d.metadata['user-otel-ctx'],65536))) then return nil end
  return item
end
local function new_lineage(item,raw,provenance,job)
  local edge=item.data.payload.edge
  return {v=1,current={v=1,id=item.id,sha1=redis.sha1hex(raw),generation=item.genID,kind=item.data.kind,incoming=edge.incoming,outgoing=edge.outgoing,job_id=job,provenance=provenance}}
end
-- Go EnqueueItem: an item scored before the (pinned) enqueue time moves the
-- partition pointer to that time, otherwise the pointer is the item score. A
-- timed item (sleep, wait) is scored at its wake time, which the caller gives.
local function pointer_second(timed,score_at,score,prepared)
  if timed then return math.floor(score_at/1000) end
  if score<prepared then return math.floor(prepared/1000) end
  return math.floor(score/1000)
end
-- One item of a batch: Go handleGeneratorStepPlanned targets the step through
-- edge.gen; sleep and waitForEvent members are parked on edge.outgoing.
local function planned_item(p,c,w,sw,parent_outgoing,mdid,expected_event_ids)
  local a=p.successor_args
  local fresh=ordinary_item(a[1],nil,expected_event_ids)
  if not fresh then return nil end
  local fid,edge=fresh.data.identifier,fresh.data.payload.edge
  local run_at=p.kind=='sleep' and p.at_ms or c.generated.prepared_at_ms
  local score_at=p.at_ms or c.generated.prepared_at_ms
  local score,pointer=number(a[3],1,MAX),number(a[4],1,MAX)
  local pf=sw.source['function'].priority_factor or 0
  local shift=p.at_ms and 0 or pf*1000
  if fresh.id~=p.successor_id or fresh.data.kind~='edge' or fresh.genID~=1 or fresh.data.atts~=0 or fresh.data.maxAtts~=sw.source['function'].retries+1 or fresh.data.groupID~=c.generated.group or (fresh.data.pf or 0)~=pf or (fresh.data.identifier.pf or 0)~=pf or fresh.at~=run_at-shift or fresh.eat~=c.generated.prepared_at_ms or fresh.wt~=run_at or edge.incoming~=sw.source['function'].step_id or fid.runID~=w.identity.runId or fid.wID~=w.identity.functionId or fid.aID~=w.identity.accountId or fid.wsID~=w.identity.envId or fid.appID~=w.identity.appId or fid.wv~=sw.source['function'].version or fid.evtID~=sw.source.internal_event_id or (fid.key~=nil and fid.key~=mdid.key) or not score or not pointer or pointer~=pointer_second(p.at_ms~=nil,score_at,score,c.generated.prepared_at_ms) or (p.at_ms and score~=p.at_ms) or a[5]~=decimal(c.generated.prepared_at_ms) or a[7]~=w.identity.functionId or a[8]~=w.identity.accountId or a[9]~=w.identity.runId or a[10]~='0' or a[11]~='{"fv":0}' or a[12]~='{}' or a[13]~='' or a[14]~='' then return nil end
  if p.kind=='run' then
    if edge.gen~=p.opcode_id or edge.outgoing~=parent_outgoing then return nil end
  elseif edge.gen~=nil or edge.outgoing~=p.opcode_id then return nil end
  return {id=p.successor_id,opcode=p.opcode_id,raw=a[1],score=score,pointer=pointer}
end
local function positive_score(s,integral)
  local n=tonumber(s)
  if not n or n~=n or n<=0 or n>MAX or (integral and math.floor(n)~=n) then return nil end
  return n
end
owned_dequeue_plan=function(p,w,partition,global,accountpart,account,ready,scavenger,other_account)
  local partitionraw=p[6]
  if ready and global>ready/1000 then
    global=ready/1000;accountpart=global;account=other_account and math.min(other_account,global) or global
    partition.forceAtMS=nil
    local ok,encoded=pcall(cjson.encode,partition);if not ok or #encoded>65536 then return nil end
    partitionraw=encoded
  end
  return {partitionraw=partitionraw,global=global,accountpart=accountpart,account=account,scavenger=scavenger}
end
continue_plan=function(e,w,sw,state,item,raw,started,now,partition,captured,last)
  local expected_event_ids=schedule_event_ids(sw)
  if not expected_event_ids then return nil end
  local p=decode(captured,10485760)
  local capture=w.continuation.v==3 and 7 or 2
  if not p or p[1]~=capture or #p~=12 or type(p[12])~='table' or p[12].v~=capture then return nil end
  local x,c=p[12],w.continuation
  local out=e.semantic.saved_output
  local reason=x.refusal or nil
  local planning=c.v==4
  local state_size=number(x.md[13],0,MAX)
  local step_count=number(x.md[15],0,COUNTER)
  local metadata_size=number(x.md[16],0,MAX)
  local stack=number(x.stack,0,COUNTER)
  local pending=number(x.pending[1],0,MAX)
  if not state_size or not step_count or not metadata_size or not stack or not pending or stack~=step_count or tonumber(x.metadata_fields)~=16 or not str(x.md[7],65536) or x.md[2]~='5' then reason=reason or 'invalid_state_accounting' end
  -- Output admission uses the actual loaded size, just like validateStateSize;
  -- subtraction of retained input happens only in the first-save accounting.
  if state_size and (state_size+#out>33554432 or state_size+#out>MAX) then reason=reason or 'state_overflow' end
  local run_count=number(p[9],1,MAX)
  local save,has_pending,gated='new',false,false
  if planning then
    -- Go SavePending replaces the set; a batch is only planned from a
    -- discovery item, when nothing is outstanding and it is the only item.
    has_pending=#c.plan>1
    if pending~=0 then reason=reason or 'unsupported_pending_topology' end
    if x.planned_free~=true then reason=reason or 'invalid_successor_topology' end
  else
    save=x.action==false and 'new' or (x.action==out and 'same' or 'different')
    -- Go handleStepFailed returns on ErrDuplicateResponse; unlike ordinary
    -- success this must never discover or ACK the predecessor.
    if c.v==3 and save=='different' then reason=reason or 'different_error_output' end
    if pending then has_pending=save=='different' and false or (save=='new' and (pending-(x.pending[2] and 1 or 0)>0) or (save=='same' and pending>0)) end
    local action_type=p[2][14][1]
    local pending_type=p[2][17][1]
    if (action_type~='hash' and action_type~='none') or not number(x.action_len,0,4194304) or (save~='different' and pending_type~='set' and pending_type~='none') then
      save='not_applied'; has_pending=cjson.null
    end
    local remaining=pending and pending-((save=='new' and x.pending[2]) and 1 or 0)
    -- Go shouldEnqueueDiscovery: no discovery while steps are pending. The
    -- other items of the batch must still exist to make progress.
    if remaining and remaining>0 and (save=='new' or save=='same') and run_count and run_count>=2 then gated=true
    elseif not remaining or remaining>0 then reason=reason or 'unsupported_pending_topology' end
    if save=='new' and stack and stack>=10000 then reason=reason or 'stack_bound' end
  end
  local next_size=state_size and state_size+#out-(x.input and #x.input or 0)
  local next_metadata=metadata_size and metadata_size+math.max(c.metadata_delta,0)
  if not planning and save=='new' and (not next_size or not integer(next_size,0,MAX) or not step_count or step_count>=COUNTER or not next_metadata or not integer(next_metadata,0,MAX)) then reason=reason or 'accounting_overflow' end
  for _,v in ipairs(x.unsupported_counts) do if v~='0' then reason=reason or 'unsupported_queue_topology' end end
  for _,v in ipairs(x.unsupported) do if v~=false then reason=reason or 'unsupported_queue_topology' end end
  if x.md[12]=='true' or x.md[12]=='1' then reason=reason or 'unsupported_ai_profile' end
  if not integer(started,315532800000,TIME_MAX) then reason=reason or 'unstarted_continuation' end
  local mdid=decode(sw.metadata.id)
  local job=w.identity.functionId..':'..mdid.key..'-'..c.opcode_id..(c.v==3 and '-failure' or '')
  local successor_kind=c.v==3 and 'edge-error' or 'edge'
  local handoff,currentraw,successor,successor_score,pointer,fresh,fid='new',nil,nil,nil,nil,nil,nil
  local planned={}
  if planning then
    handoff='planned'
    local parent=item.data.payload.edge.outgoing
    if parent=='' then parent='$trigger' end
    local rv=x.md[6]=='-1' and c.negotiated_rv or tonumber(x.md[6])
    if #c.plan>1 and (not rv or rv<2) then reason=reason or 'unsupported_parallel_request_version' end
    for _,member in ipairs(c.plan) do
      local built=planned_item(member,c,w,sw,parent,mdid,expected_event_ids)
      if not built then return nil end
      planned[#planned+1]=built
      successor_score=successor_score and math.min(successor_score,built.score) or built.score
      pointer=pointer and math.min(pointer,built.pointer) or built.pointer
    end
  else
    fresh=ordinary_item(e.semantic.prepared_successor,nil,expected_event_ids)
    if not fresh then return nil end
    fid=fresh.data.identifier
    local a=c.successor_args
    successor_score=number(a[3],1,MAX)
    -- A sleep successor runs at run_at_ms (item at, wall time and score); every other
    -- successor runs at preparation time.
    local run_at=c.generated.run_at_ms or c.generated.prepared_at_ms
    -- A held (WaitForEvent) successor is runnable now but scored at hold_until_ms.
    local score_at=c.generated.hold_until_ms or run_at
    pointer=number(a[4],1,MAX)
    local pf=sw.source['function'].priority_factor or 0
    local timed=(c.generated.run_at_ms or c.generated.hold_until_ms)~=nil
    local shift=timed and 0 or pf*1000
    if fresh.id~=c.successor_id or fresh.data.kind~=successor_kind or fresh.genID~=1 or fresh.data.atts~=0 or fresh.data.maxAtts~=sw.source['function'].retries+1 or fresh.data.groupID~=c.generated.group or (fresh.data.pf or 0)~=pf or (fresh.data.identifier.pf or 0)~=pf or fresh.at~=run_at-shift or fresh.eat~=c.generated.prepared_at_ms or fresh.wt~=run_at or fresh.data.payload.edge.incoming~=sw.source['function'].step_id or fresh.data.payload.edge.outgoing~=c.opcode_id or fresh.data.payload.edge.gen~=nil or fid.runID~=w.identity.runId or fid.wID~=w.identity.functionId or fid.aID~=w.identity.accountId or fid.wsID~=w.identity.envId or fid.appID~=w.identity.appId or fid.wv~=sw.source['function'].version or fid.evtID~=sw.source.internal_event_id or not successor_score or not pointer or pointer~=pointer_second(timed,score_at,successor_score,c.generated.prepared_at_ms) or ((c.generated.run_at_ms or c.generated.hold_until_ms) and successor_score~=score_at) or a[5]~=decimal(c.generated.prepared_at_ms) or a[7]~=w.identity.functionId or a[8]~=w.identity.accountId or a[9]~=w.identity.runId or a[10]~='0' or a[11]~='{"fv":0}' or a[12]~='{}' or a[13]~='' or a[14]~='' then return nil end
  end
  if gated then handoff='pending'
  elseif not planning then
    currentraw=e.semantic.prepared_successor
    successor=fresh
    if c.successor_id==w.item_id then handoff='none'
    elseif x.successor then
      successor=ordinary_item(x.successor,nil,expected_event_ids)
      if not successor then reason=reason or 'malformed_successor'
      else
        local i=successor.data.identifier
        if successor.id~=c.successor_id then reason=reason or 'malformed_successor'
        elseif not ol_absent(successor.leaseID) then reason=reason or 'leased_successor'
        elseif i.runID~=w.identity.runId or i.wID~=w.identity.functionId or i.aID~=w.identity.accountId or i.wsID~=w.identity.envId or i.appID~=w.identity.appId then handoff='none'
        else
          local se=successor.data.payload.edge
          local rs,sc,ri,st=positive_score(x.successor_members[1],true),x.successor_members[2],positive_score(x.successor_members[3],true),positive_score(x.successor_members[4],true)
          if successor.id~=c.successor_id or successor.data.kind~=successor_kind or successor.genID~=1 or successor.data.atts~=0 or successor.data.maxAtts~=fresh.data.maxAtts or i.wv~=fid.wv or i.evtID~=fid.evtID or (i.key~=nil and i.key~=mdid.key) or se.incoming~=fresh.data.payload.edge.incoming or se.outgoing~=c.opcode_id or se.gen~=nil or (successor.jobID~=nil and successor.jobID~=job) or not rs or rs~=successor_score or (not c.generated.run_at_ms and (successor.at>successor.eat or successor.wt~=successor.eat)) or (c.generated.run_at_ms and successor.wt~=successor.at) or sc~=false or rs~=ri or rs~=st then reason=reason or 'invalid_successor_topology' end
          handoff='preserved'; currentraw=x.successor
        end
      end
    elseif x.seen~=false then handoff='none' end
    -- An absent item cannot legitimize orphan queue/index memberships. In
    -- particular a seen collision must not ACK us while leaving corrupt work,
    -- and a new enqueue must not silently overwrite that unsupported topology.
    if c.successor_id~=w.item_id and x.successor==false then
      for _,member in ipairs(x.successor_members) do
        if member~=false then reason=reason or 'invalid_successor_topology' end
      end
    end
    if not run_count or run_count~=(handoff=='preserved' and 2 or 1) then reason=reason or 'extra_run_work' end
    if type(x.run_members)~='table' or not run_count or x.run_members[1]~=run_count*2 then reason=reason or 'invalid_run_index' end
  end
  local next={phase='scheduled',cur=c.successor_id,epoch=state.epoch,tok='',exp=0,lease=''}
  local lineage
  local provenance=last and last.id
  local prevjob=raw and item.jobID or nil
  if last and last.result.lineage then provenance=last.result.lineage.current.provenance; prevjob=last.result.lineage.current.job_id end
  if reason then
    next={phase='blocked',cur=state.cur,epoch=state.epoch,tok=state.tok,exp=state.exp,lease=state.lease}
    lineage=new_lineage(item,raw,provenance,prevjob or sw.job_id)
    handoff='not_applied'
    if planning then save='not_applied'; has_pending=cjson.null end
  elseif handoff=='planned' or handoff=='pending' then
    -- ACK without a single successor: the released predecessor stays `cur`
    -- and any queued item of the run may be claimed next.
    next.cur=w.item_id
    lineage=new_lineage(item,raw,w.id,prevjob or sw.job_id)
  elseif handoff=='none' then next.phase='blocked'; next.cur=''; lineage={v=1,current=cjson.null}; reason='duplicate_no_viable_successor'
  else lineage=new_lineage(successor,currentraw,w.id,job) end
  local result={state=next,item_sha1=lineage.current==cjson.null and cjson.null or lineage.current.sha1,generation=lineage.current==cjson.null and cjson.null or lineage.current.generation,started_at_ms=started,result_version=2,lineage=lineage,continuation={v=(c.v==3 and 2) or (planning and 3) or 1,save=save,has_pending=has_pending,successor=handoff,go_effects=handoff~='not_applied',blocked_reason=reason or cjson.null}}
  -- Plan every enqueue/dequeue pointer, partition re-encoding and receipt before
  -- the first write. No Go helper with additional reads runs during commit.
  local global=positive_score(p[8][4])
  local accountpart=positive_score(p[8][6])
  local account=positive_score(p[8][5])
  local function head_without(head,member)
    local rows=head[2]; local earliest=false
    for i=1,#rows,2 do
      local n=positive_score(rows[i+1]); if not n then return nil end
      if rows[i]~=member and not earliest then earliest=n end
    end
    return earliest
  end
  local other_ready=head_without(p[10][1],w.item_id)
  local other_scav=head_without(p[10][2],w.item_id)
  local other_account=head_without(p[10][3],w.identity.functionId)
  if not global or not accountpart or not account or other_ready==nil or other_scav==nil or other_account==nil then return nil end
  local planned_global,planned_accountpart,planned_account=global,accountpart,account
  local function set_pointer(v)
    planned_global=v; planned_accountpart=v
    planned_account=other_account and math.min(other_account,v) or v
  end
  local enqueues=handoff=='new' or handoff=='planned'
  if enqueues and global>pointer and c.generated.prepared_at_ms>(partition.forceAtMS or 0) then set_pointer(pointer) end
  local ready=other_ready
  if enqueues then ready=ready and math.min(ready,successor_score) or successor_score end
  local ack=owned_dequeue_plan(p,w,partition,planned_global,planned_accountpart,planned_account,ready,other_scav,other_account)
  if not ack then return nil end
  local resultbytes=resultjson(result)
  local receipt='{"v":1,"id":'..cjson.encode(w.id)..',"digest":'..cjson.encode(ARGV[2])..',"kind":"continue","result":'..resultbytes..'}'
  if #receipt>65536 or not ol_receipt(decode(receipt),w.id) then return nil end
  local effective_rv=x.md[6]=='-1' and c.negotiated_rv or tonumber(x.md[6])
  local force_plan=x.md[8]=='1' or x.md[8]=='true'
  -- Go: HandleGeneratorResponse sets ForceStepPlan for a batch;
  -- maybeResetForceStepPlan only runs when discovery is enqueued.
  local reset=effective_rv>=2 and force_plan and handoff~='pending' and not planning
  local set=planning and #c.plan>1
  local update=x.md[6]=='-1' or reset or set
  local die=(set or (force_plan and not reset)) and '1' or '0'
  return {planned=planned,result=result,resultbytes=resultbytes,receipt=receipt,save=save,metadata_update=update,next_size=next_size,next_metadata=next_metadata,next_count=step_count and step_count+1,go_effects=handoff~='not_applied',handoff=handoff,partitionraw=ack.partitionraw,global=ack.global,accountpart=ack.accountpart,account=ack.account,scavenger=ack.scavenger,score=successor_score,rv=decimal(effective_rv),die=die,raw=currentraw}
end
owned_dequeue_write=function(plan,w,seen_key)
    redis.call('HDEL',KEYS[2],w.item_id)
    redis.call('DEL',KEYS[12])
    redis.call('ZREM',KEYS[4],w.item_id)
    redis.call('SETEX',KEYS[seen_key],3600,'')
    redis.call('ZREM',KEYS[6],w.item_id)
    if plan.scavenger then redis.call('ZADD',KEYS[5],plan.scavenger,w.identity.functionId) else redis.call('ZREM',KEYS[5],w.identity.functionId) end
    redis.call('ZREM',KEYS[10],w.item_id)
    redis.call('ZREM',KEYS[11],w.item_id)
    redis.call('ZADD',KEYS[7],plan.global,w.identity.functionId)
    redis.call('ZADD',KEYS[9],plan.accountpart,w.identity.functionId)
    redis.call('ZADD',KEYS[8],plan.account,w.identity.accountId)
    redis.call('HSET',KEYS[3],w.identity.functionId,plan.partitionraw)
end
continue_write=function(plan,e,w)
  local c=w.continuation
  local state=plan.result.state
  if plan.go_effects then
    if plan.handoff=='planned' then
      -- Go savePending.lua, then one queue item per step of the batch.
      redis.call('DEL',KEYS[17])
      for _,member in ipairs(plan.planned) do
        if #plan.planned>1 then redis.call('SADD',KEYS[17],member.opcode) end
        redis.call('HSET',KEYS[2],member.id,member.raw)
        redis.call('ZADD',KEYS[4],member.score,member.id)
        redis.call('ZADD',KEYS[10],member.score,member.id)
        redis.call('ZADD',KEYS[21],member.score,member.id)
      end
    elseif plan.save=='new' then
      redis.call('HSET',KEYS[13],'state_size',decimal(plan.next_size),'step_count',decimal(plan.next_count))
      if c.metadata_delta>0 then redis.call('HSET',KEYS[13],'metadata_size',decimal(plan.next_metadata)) end
      redis.call('HSET',KEYS[14],c.opcode_id,e.semantic.saved_output)
      redis.call('RPUSH',KEYS[16],c.opcode_id)
      redis.call('SREM',KEYS[17],c.opcode_id)
    end
    -- updateMetadata's initial negotiation plus maybeResetForceStepPlan.
    if plan.metadata_update then redis.call('HSET',KEYS[13],'rv',plan.rv,'die',plan.die) end
    if plan.handoff=='new' then
      redis.call('HSET',KEYS[2],c.successor_id,plan.raw)
      redis.call('ZADD',KEYS[4],plan.score,c.successor_id)
      redis.call('ZADD',KEYS[10],plan.score,c.successor_id)
      redis.call('ZADD',KEYS[21],plan.score,c.successor_id)
    end
    -- ACK only the leased predecessor; foreign collision bytes/seen survive.
    owned_dequeue_write(plan,w,20)
  end
  -- Record release/block/current before the insert-once receipt, which is last.
  -- A step of a batch that leaves others pending only drops its own lease (the
  -- item is gone). Any other outcome of an item with its own lease (discovery,
  -- a new batch, a block) moves the record to that outcome, like Go's single
  -- discovery item after the last pending step is saved.
  if w.owned~='main' then redis.call('HDEL',KEYS[1],'o:'..w.item_id) end
  if w.owned=='main' or plan.handoff~='pending' then
    redis.call('HSET',KEYS[1],'phase',state.phase,'cur',state.cur,'epoch',decimal(state.epoch),'tok',state.tok,'exp',decimal(state.exp),'lease',state.lease,'last_op',w.id)
  end
  if plan.result.continuation.blocked_reason~=cjson.null then redis.call('HSET',KEYS[1],'blocked_reason',plan.result.continuation.blocked_reason) end
  redis.call('HSET',KEYS[1],'op:'..w.id,plan.receipt)
end
continue_matches=function(e,w,result)
  if not validresult(result) or result.result_version~=2 or not result.continuation then return false end
  local p=decode(e.prestate,10485760)
  if not p or p[1]~=(w.continuation.v==3 and 7 or 2) or not str(p[5],262144) then return false end
  local partition=decode(p[6])
  local started=type(p[7])=='table' and started_ms(p[7][2])
  local last=p[4] and decode(p[4]) or nil
  if not partition or not started then return false end
  local lineage=decode(e.semantic.predecessor_lineage,4194304)
  local sw=lineage and decode(lineage.schedule_witness,2097152)
  if not sw or (sw.v~=1 and sw.v~=2) or (sw.v==1 and (#lineage.schedule_witness>524288 or #e.semantic.predecessor_lineage>2097152)) then return false end
  local expected_event_ids=schedule_event_ids(sw)
  if not expected_event_ids then return false end
  -- A resolved start is admitted only from its retained real Retry origin.
  -- Claim/renew may change its hash and generation but not its origin identity.
  local resolved=nil
  if last and ol_receipt(last,last.id) and same(last.result.state,w.expected)
      and last.result.lineage and last.result.lineage.current~=cjson.null then
    local current=last.result.lineage.current
    local origin=ol_read(KEYS[1],current.provenance)
    local initial=origin and origin.result.lineage and origin.result.lineage.current
    if current.kind=='start' and current.incoming==sw.source['function'].step_id
        and current.outgoing=='$trigger' and current.id==w.item_id
        and current.sha1==redis.sha1hex(p[5]) and origin and origin.kind=='retry'
        and initial and initial~=cjson.null then
      local same_origin=true
      for _,f in ipairs({'id','kind','incoming','outgoing','job_id','provenance'}) do
        if current[f]~=initial[f] then same_origin=false end
      end
      if same_origin then resolved=current.incoming end
    end
  end
  local original=ordinary_item(p[5],resolved,expected_event_ids)
  if not original then return false end
  local plan=continue_plan(e,w,sw,w.expected,original,p[5],started,w.continuation.generated.prepared_at_ms,partition,e.prestate,last)
  if not plan then return false end
  local a,b=plan.result,result
  if not same(a.state,b.state) or a.item_sha1~=b.item_sha1 or a.generation~=b.generation or a.started_at_ms~=b.started_at_ms then return false end
  for _,f in ipairs({'v','save','has_pending','successor','blocked_reason','go_effects'}) do if a.continuation[f]~=b.continuation[f] then return false end end
  local ac,bc=a.lineage.current,b.lineage.current
  if ac==cjson.null or bc==cjson.null then return ac==bc end
  for _,f in ipairs({'v','id','sha1','generation','kind','incoming','outgoing','job_id','provenance'}) do if ac[f]~=bc[f] then return false end end
  return true
end
