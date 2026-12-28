local envelope,w,sw=load_catalog()
if not envelope then return reply('PREFLIGHT') end
local mode=ARGV[3]
if mode~='apply' and mode~='prepare' and mode~='authorize' then return reply('PREFLIGHT') end
local kind=w.kind
local id=w.identity
local run,fn,account=id.runId,id.functionId,id.accountId
local itemid=w.item_id
local recordtype=redis.call('TYPE',KEYS[1]).ok
if recordtype=='none' then return reply('NO_RECORD') end
if recordtype~='hash' then return reply('INVARIANT') end
for _,f in ipairs({'sched','source','run','fn','account','env','app'}) do if redis.call('HSTRLEN',KEYS[1],f)>128 then return reply('INVARIANT') end end
local association=redis.call('HMGET',KEYS[1],'sched','source','run','fn','account','env','app')
for i,v in ipairs({w.sched,w.source,run,fn,account,id.envId,id.appId}) do if association[i]~=v then return reply('FOREIGN') end end
local r=permanent(w,sw)
if not r then return reply('INVARIANT') end
-- Historical proof precedes mutable current/item requirements. It never
-- confers dispatch authority and remains valid after later continuations.
local state,owned,lastid=nil,'main',nil
if kind~='terminal_intent' and kind~='finalize_cleanup' and not w.finalizing then
  state,owned,lastid=item_state(r,sw,itemid)
  if not state then return reply('INVARIANT') end
end
local saved=bounded_hget(KEYS[1],'op:'..w.id,65536)
if saved==nil then return reply('INVARIANT') end
if saved and mode=='apply' then
  local receipt=decode(saved)
  if not validreceipt(receipt,w.id) or not operation_result_matches(envelope,w,receipt.result) then return reply('INVARIANT') end
  if receipt.digest~=ARGV[2] or receipt.kind~=kind then return reply('CONFLICT') end
  if kind=='terminal_intent' and not terminal_record_matches(w) then return reply('CONFLICT') end
  if w.finalizing and not finalizing_record_matches(w) then return reply('CONFLICT') end
  if w.kind=='finalize_cleanup' then local finished=live_state(r,sw);if not finished or finished.phase~='finished' then return reply('INVARIANT') end end
  -- Item epochs are only ordered against the record's own lease.
  if state and owned=='main' and receipt.result.state.epoch>state.epoch then return reply('INVARIANT') end
  return {'ALREADY',resultjson(receipt.result)}
end
if not state then
  if kind=='terminal_intent' then
    state,owned,lastid=item_state(r,sw,itemid)
  else
    state=live_state(r,sw)
    lastid=state and state.epoch>0 and r[15] or nil
  end
end
if not state then return reply('INVARIANT') end
w.owned=owned
local epoch,exp=state.epoch,state.exp
local last=lastid and ol_read(KEYS[1],lastid) or nil
if state.phase~=(w.finalizing and 'finalizing' or 'scheduled') then return reply(kind=='terminal_intent' and state.phase=='finalizing' and 'CONFLICT' or 'STALE') end
if w.finalizing and not finalizing_record_matches(w) then return reply('INVARIANT') end
if state.cur~=w.item_id then return reply('STALE') end
-- The first claim of a free item starts that item's lineage.
local fresh=owned=='free'
local captured=snapshot(w)
if not captured then return reply('INVARIANT') end
if mode=='apply' and captured~=envelope.prestate then return reply(same(state,w.expected) and 'INVARIANT' or 'STALE') end
if not same(state,w.expected) then return reply('STALE') end
local now=clock_ms()
if not now then return reply('PREFLIGHT') end
if mode~='authorize' and now>=envelope.send_deadline_ms then return reply('DEADLINE') end
local raw=redis.call('HGET',KEYS[2],itemid)
if not raw then return reply(epoch>0 and 'INVARIANT' or 'STALE') end
-- A fresh operation must not bless effects changed outside the ownership writer.
-- Old operation receipts above remain read-only historical proof.
if last and redis.sha1hex(raw)~=last.result.item_sha1 then return reply('INVARIANT') end
if (kind=='claim' or kind=='scavenge') and raw~=w.raw then return reply('STALE') end
if epoch==0 then
  local initial=redis.call('HGET',KEYS[1],'item_sha1')
  if not hex(initial,40) or redis.sha1hex(raw)~=initial then return reply('INVARIANT') end
end
local item=decode(raw)
if not item or type(item.data)~='table' or type(item.data.identifier)~='table' then return reply('INVARIANT') end
if last and item.genID~=last.result.generation then return reply('INVARIANT') end
local data=item.data
local ident=data.identifier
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
  if type(witness.source)~='table' or not ulid(witness.source.internal_event_id) then return nil end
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
local expected_event_ids=schedule_event_ids(sw)
if not expected_event_ids then return reply('INVARIANT') end
if item.id~=itemid or item.wfID~=fn or item.wsID~=id.envId or ident.runID~=run or ident.wID~=fn or ident.aID~=account or ident.wsID~=id.envId or ident.appID~=id.appId or data.wsID~=id.envId then return reply('FOREIGN') end
if data.kind~=w.item_kind then return reply('FOREIGN') end
local function allowed(t,names)
  local count=0
  for k,_ in pairs(t) do count=count+1; if count>32 or not names[k] then return false end end
  return true
end
if not allowed(item,{id=true,at=true,wt=true,wfID=true,wsID=true,genID=true,data=true,eat=true,leaseID=true,pt=true,sc=true,jobID=true,rf=true,rat=true}) or not allowed(data,{groupID=true,wsID=true,kind=true,identifier=true,atts=true,maxAtts=true,payload=true,metadata=true,pf=true}) or not allowed(ident,{runID=true,wID=true,wv=true,evtID=true,eventIDs=true,key=true,aID=true,wsID=true,appID=true,pf=true}) then return reply('PREFLIGHT') end
if not integer(item.genID,1,COUNTER) or not integer(item.at,1,TIME_MAX) or not integer(item.wt,1,TIME_MAX) or not integer(item.eat,1,TIME_MAX) or not integer(data.atts,0,COUNTER) or not integer(data.maxAtts,1,COUNTER) or not integer(ident.wv,1,COUNTER) or not integer(item.sc or 0,0,COUNTER) or not integer(item.pt or 0,0,TIME_MAX) or not ulid(ident.evtID) or not same_event_ids(ident.eventIDs,expected_event_ids) or ident.evtID~=expected_event_ids[1] or (data.pf and not integer(data.pf,-43200,43200)) or (ident.pf and not integer(ident.pf,-43200,43200)) or not uuid(data.groupID) then return reply('PREFLIGHT') end
if item.jobID~=nil and not str(item.jobID,256) then return reply('PREFLIGHT') end
if item.rf~=nil and not str(item.rf,256) then return reply('PREFLIGHT') end
if not integer(item.rat or 0,0,TIME_MAX) then return reply('PREFLIGHT') end
if data.metadata~=nil then
  if type(data.metadata)~='table' or not allowed(data.metadata,{['user-otel-ctx']=true}) then return reply('PREFLIGHT') end
  if data.metadata['user-otel-ctx'] and not str(data.metadata['user-otel-ctx'],65536) then return reply('PREFLIGHT') end
end
if (ident.key~=nil and not str(ident.key,65536)) or type(data.payload)~='table' or not allowed(data.payload,{edge=true}) or type(data.payload.edge)~='table' then return reply('PREFLIGHT') end
local edge=data.payload.edge
if not allowed(edge,{incoming=true,outgoing=true,gen=true}) or (edge.gen~=nil and (not str(edge.gen,1024) or #edge.gen==0)) or not str(edge.incoming,65536) or not str(edge.outgoing,65536) or (data.kind=='start' and not ((edge.incoming=='$trigger' and edge.outgoing=='') or (last and last.result.lineage and last.result.lineage.current~=cjson.null and last.result.lineage.current.incoming==edge.incoming and last.result.lineage.current.outgoing==edge.outgoing and edge.incoming==sw.source['function'].step_id and edge.outgoing=='$trigger'))) or ((data.kind=='edge' or data.kind=='edge-error') and (#edge.incoming==0 or #edge.outgoing==0)) then return reply('PREFLIGHT') end
if last and last.result.lineage then
  local c=last.result.lineage.current
  if c==cjson.null or c.kind~=data.kind or c.incoming~=edge.incoming or c.outgoing~=edge.outgoing then return reply('INVARIANT') end
end
local lease=item.leaseID
if lease==cjson.null then lease=nil end
if lease and not ulid(lease) then return reply('INVARIANT') end
if state.exp>0 and lease~=state.lease then return reply('INVARIANT') end
-- state.Identifier uses Go int/int64 tokens, while cjson erases their spelling
-- and duplicate-field errors. Parse only this bounded profile from original
-- bytes: ten canonical fields, at most 1000 event IDs, and no nested/unknown
-- or alias fields.
-- Like partition_lexical below, decode quoted keys before duplicate detection.
-- Keep raw metadata untouched; this is validation, never normalization.
local function metadata_identifier(raw)
  if not str(raw,262144) then return nil end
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
  local strings={runID=true,wID=true,evtID=true,key=true,aID=true,wsID=true,appID=true}
  local function event_ids()
    if raw:sub(pos,pos)~='[' then return nil end
    pos=pos+1; ws()
    local events,seen={},{}
    while true do
      local event=quoted()
      if not ulid(event) or seen[event] then return nil end
      events[#events+1]=event
      if #events>1000 then return nil end
      seen[event]=true
      ws()
      local delimiter=raw:sub(pos,pos)
      if delimiter==']' then pos=pos+1; break end
      if delimiter~=',' then return nil end
      pos=pos+1; ws()
    end
    return #events>0 and events or nil
  end
  ws(); if raw:sub(pos,pos)~='{' then return nil end; pos=pos+1
  local result,seen,count={},{},0
  while true do
    ws(); local key=quoted()
    if not key or seen[key] or (not strings[key] and key~='wv' and key~='pf' and key~='eventIDs') then return nil end
    seen[key]=true; count=count+1; if count>10 then return nil end
    ws(); if raw:sub(pos,pos)~=':' then return nil end; pos=pos+1; ws()
    local value
    if strings[key] then
      value=quoted()
      if not value or not str(value,key=='key' and 65536 or 36) then return nil end
    elseif key=='eventIDs' then
      value=event_ids()
    elseif key=='pf' and raw:sub(pos,pos+3)=='null' then
      -- A nil Go *int64 carries no priority, equivalent to absent/zero here.
      value=cjson.null; pos=pos+4
    else
      local first=pos
      while pos<=n and not raw:sub(pos,pos):match('[,} \t\r\n]') do pos=pos+1 end
      local token=raw:sub(first,pos-1)
      if not token:match('^-?%d+$') then return nil end
      local magnitude=token:gsub('^-','')
      if (#magnitude>1 and magnitude:sub(1,1)=='0') or #magnitude>10 or (#magnitude==10 and magnitude>'2147483647') then return nil end
      value=tonumber(token)
      if (key=='wv' and not integer(value,1,COUNTER)) or (key=='pf' and not integer(value,-43200,43200)) then return nil end
    end
    if value==nil then return nil end
    result[key]=value
    ws(); local delimiter=raw:sub(pos,pos)
    if delimiter=='}' then pos=pos+1; break end
    if delimiter~=',' then return nil end; pos=pos+1
  end
  ws(); if pos~=n+1 then return nil end
  for _,key in ipairs({'runID','wID','wv','evtID','eventIDs','aID','wsID','appID'}) do
    if not seen[key] then return nil end
  end
  return result
end
local metadata=redis.call('HMGET',KEYS[13],'id','sat','rv','die','hasAI')
local mdid=metadata_identifier(metadata[1])
local mdpf=mdid and mdid.pf
if mdpf==nil or mdpf==cjson.null then mdpf=0 end
local pinned=metadata_identifier(sw.metadata.id)
if not pinned or type(pinned.key)~='string' or not same_event_ids(pinned.eventIDs,expected_event_ids) or not mdid or mdid.key~=pinned.key or mdid.wv~=pinned.wv or mdid.evtID~=pinned.evtID or not same_event_ids(mdid.eventIDs,pinned.eventIDs) or mdid.runID~=run or mdid.wID~=fn or mdid.aID~=account or mdid.wsID~=id.envId or mdid.appID~=id.appId or mdid.wv~=ident.wv or mdid.evtID~=ident.evtID or not same_event_ids(mdid.eventIDs,ident.eventIDs) or mdpf~=(ident.pf or 0) or (ident.key~=nil and mdid.key~=ident.key) then return reply('INVARIANT') end
if (kind=='terminal_intent' or w.finalizing) and metadata[1]~=sw.metadata.id then return reply('INVARIANT') end
local started=started_ms(metadata[2])
if last and started~=last.result.started_at_ms then return reply('INVARIANT') end
if not started then return reply('PREFLIGHT') end
if not metadata[3] or not metadata[3]:match('^%-?%d+$') or not integer(tonumber(metadata[3]),-1,COUNTER) or (metadata[4]~='true' and metadata[4]~='false' and metadata[4]~='1' and metadata[4]~='0') or (metadata[5]~='true' and metadata[5]~='false' and metadata[5]~='1' and metadata[5]~='0') then return reply('PREFLIGHT') end
-- QueuePartition is flat. Preserve its raw bytes, but reject cjson's coercion
-- of Go int64 fields from decimal/exponent tokens and ambiguous decoded keys.
local function partition_lexical(raw)
  if not str(raw,65536) then return false end
  local pos=1
  local function ws()
    while pos<=#raw and (raw:sub(pos,pos)==' ' or raw:sub(pos,pos)=='\t' or raw:sub(pos,pos)=='\r' or raw:sub(pos,pos)=='\n') do pos=pos+1 end
  end
  local function quoted()
    if raw:sub(pos,pos)~='"' then return nil end
    local start=pos
    pos=pos+1
    while pos<=#raw do
      local c=raw:sub(pos,pos)
      if c=='"' then pos=pos+1; return raw:sub(start,pos-1) end
      if c=='\\' then pos=pos+2 else pos=pos+1 end
    end
    return nil
  end
  ws(); if raw:sub(pos,pos)~='{' then return false end; pos=pos+1
  local seen={}; local count=0
  ws(); if raw:sub(pos,pos)=='}' then return false end
  while pos<=#raw do
    ws(); local keyraw=quoted(); if not keyraw then return false end
    local ok,key=pcall(cjson.decode,keyraw)
    if not ok or type(key)~='string' or seen[key] then return false end
    seen[key]=true; count=count+1; if count>8 then return false end
    ws(); if raw:sub(pos,pos)~=':' then return false end; pos=pos+1; ws()
    local value
    if raw:sub(pos,pos)=='"' then value=quoted(); if not value then return false end
    else
      local start=pos
      while pos<=#raw and raw:sub(pos,pos)~=',' and raw:sub(pos,pos)~='}' do pos=pos+1 end
      value=raw:sub(start,pos-1):gsub('[ \t\r\n]+$','')
    end
    if (key=='last' or key=='forceAtMS') and value~='null' then
      local digits=value:gsub('^%-','')
      if digits~='0' and not digits:match('^[1-9]%d*$') then return false end
    end
    ws(); local c=raw:sub(pos,pos)
    if c=='}' then pos=pos+1; ws(); return pos>#raw end
    if c~=',' then return false end; pos=pos+1
  end
  return false
end
local partitionraw=redis.call('HGET',KEYS[3],fn)
local partition=decode(partitionraw)
if not partition then return reply('INVARIANT') end
if not partition_lexical(partitionraw) then return reply('PREFLIGHT') end
if not partition or partition.id~=fn or partition.wid~=fn or partition.aID~=account or not allowed(partition,{id=true,wid=true,aID=true,wsID=true,queue=true,leaseID=true,last=true,forceAtMS=true}) then return reply('INVARIANT') end
local function optional(v) return v==nil or v==cjson.null end
if (not optional(partition.wsID) and partition.wsID~=id.envId) or (not optional(partition.queue) and partition.queue~='') or (not optional(partition.leaseID) and not ulid(partition.leaseID)) or (not optional(partition.last) and not integer(partition.last,-MAX,MAX)) or (not optional(partition.forceAtMS) and not integer(partition.forceAtMS,-MAX,MAX)) then return reply('PREFLIGHT') end
local force=optional(partition.forceAtMS) and 0 or partition.forceAtMS
local function score(k,member)
  local s=redis.call('ZSCORE',k,member)
  if not s then return false end
  local n=tonumber(s)
  if not n or n~=n or n<=0 or n>MAX then return nil end
  return n
end
local ready=score(KEYS[4],itemid)
local scav=score(KEYS[6],itemid)
local global=score(KEYS[7],fn)
local acctpart=score(KEYS[9],fn)
local acct=score(KEYS[8],account)
local runscore=score(KEYS[10],itemid)
local statusscore=score(KEYS[11],itemid)
local concurrent=score(KEYS[5],fn)
if ready==nil or scav==nil or global==nil or acctpart==nil or acct==nil or runscore==nil or statusscore==nil or concurrent==nil then return reply('PREFLIGHT') end
if (ready and not integer(ready,1,MAX)) or (scav and not integer(scav,1,TIME_MAX)) or (runscore and not integer(runscore,1,MAX)) or (statusscore and not integer(statusscore,1,MAX)) then return reply('PREFLIGHT') end
if not global or not acctpart or not acct or not runscore or not statusscore or runscore~=statusscore then return reply('INVARIANT') end
-- Every other member of the run index must be a real queued item of the run
-- (the items of one parallel batch plus the predecessor).
if kind~='continue' then
  local count=redis.call('ZCARD',KEYS[10])
  if count>1000 then return reply('INVARIANT') end
  if count~=1 then
    for _,member in ipairs(redis.call('ZRANGE',KEYS[10],0,-1)) do
      if member~=itemid then
        local other=#member<=13 and redis.call('HSTRLEN',KEYS[2],member)<=262144 and decode(redis.call('HGET',KEYS[2],member))
        if not other or type(other.data)~='table' or type(other.data.identifier)~='table' or other.data.identifier.runID~=run then return reply('INVARIANT') end
      end
    end
  end
end
-- Bounded head lookups plan pointers without reading the whole queue. A second
-- entry is needed only to compute the head after removal of our current item.
local function headwithout(k,member)
  local rows=redis.call('ZRANGE',k,0,1,'WITHSCORES')
  local earliest=false
  for i=1,#rows,2 do
    local n=tonumber(rows[i+1])
    if not n or n~=n or n<=0 or n>MAX then return nil end
    if rows[i]~=member and not earliest then earliest=n end
  end
  return earliest
end
local otherScav=headwithout(KEYS[6],itemid)
local otherReady=headwithout(KEYS[4],itemid)
local otherAccount=headwithout(KEYS[9],fn)
if otherScav==nil or otherReady==nil or otherAccount==nil then return reply('PREFLIGHT') end
if epoch==0 then
  -- Other runs of this function may hold leases (concurrency pointer set);
  -- Go leases items of one partition concurrently. Only this item's own
  -- memberships are checked.
  local initial=decode(sw.queue_args[1])
  -- Go FIFO membership can use run-ID time while item.at keeps scheduled time.
  -- Bind all initial memberships to the exact published schedule witness score.
  local initial_score=number(sw.queue_args[3],1,MAX)
  if kind~='claim' or not initial or not initial_score or raw~=sw.queue_args[1] or data.kind~='start' or data.atts~=0 or item.genID~=1 or started~=0 or metadata[3]~=sw.metadata.rv or metadata[4]~=sw.metadata.die or metadata[5]~=sw.metadata.hasAI or state.phase~='scheduled' or state.cur~=sw.item_id or not ready or scav or ready~=initial_score or runscore~=initial_score or statusscore~=initial_score then return reply('INVARIANT') end
end
if kind=='claim' then
  if state.exp>now then return reply('BUSY') end
  -- Expired ownership is recovered by scavenge, never overwritten by claim.
  if state.exp~=0 or lease or scav then return reply('STALE') end
  if not ready then return reply('STALE') end
  -- Go queue Lease admits by the queue score alone; item at/wt keep the
  -- scheduled time (a cancelled run's sleep is made due before its wake).
  if ready>now then return reply('NOT_DUE') end
  if epoch==MAX then return reply('PREFLIGHT') end
elseif kind=='scavenge' then
  if state.exp==0 or not lease or scav~=state.exp or ready then return reply('STALE') end
  if state.exp>now or ulid(lease)>now then return reply('BUSY') end
  if item.genID==COUNTER or (item.sc or 0)==COUNTER then return reply('PREFLIGHT') end
else
  if state.exp<=now or lease~=state.lease then return reply('STALE') end
  if ready or scav~=state.exp then return reply('INVARIANT') end
end
if mode=='authorize' then
  if state.phase~='scheduled' or state.exp-now<5000 then return reply('STALE') end
  return reply('AUTHORIZED')
end
if kind=='mark_started' and (state.phase~='scheduled' or data.kind~='start') then return reply('PREFLIGHT') end
if kind=='retry' then
  if mode=='prepare' then return {'PREPARED',captured,decimal(now)} end
  local plan=retry_plan(envelope,w,sw)
  if not plan then return reply('PREFLIGHT') end
  retry_write(plan,w)
  return {'APPLIED',plan.resultbytes}
end
if kind=='finalize_cleanup' then
  local plan=cleanup_plan(envelope,w,sw,state,item,raw,started,partition,captured)
  if not plan then return reply('PREFLIGHT') end
  if mode=='prepare' then return {'PREPARED',captured,decimal(now)} end
  cleanup_write(plan,w)
  return {'APPLIED',plan.resultbytes}
end
if kind=='terminal_intent' then
  local plan=terminal_plan(envelope,w,raw,item,started,last)
  if not plan then return reply('PREFLIGHT') end
  if mode=='prepare' then return {'PREPARED',captured,decimal(now)} end
  -- FIRST T1 WRITE. All parsing, result/receipt construction and fences above.
  -- The owner/current item and every Go state/queue byte remain retained.
  redis.call('HSET',KEYS[1],'phase','finalizing','term',w.terminal.payload,'term_sha',w.terminal.sha256,'fin_at',decimal(w.terminal.finished_at_ms),'last_op',w.id)
  -- An item holding its own lease (a step of a batch) takes over the record
  -- with that lease; the finalizing owner is always the record's `cur`.
  if owned~='main' then
    local t=plan.result.state
    redis.call('HSET',KEYS[1],'cur',t.cur,'epoch',decimal(t.epoch),'tok',t.tok,'exp',decimal(t.exp),'lease',t.lease)
    redis.call('HDEL',KEYS[1],'o:'..itemid)
  end
  redis.call('HSET',KEYS[1],'op:'..w.id,plan.receipt)
  return {'APPLIED',plan.resultbytes}
end
if kind=='continue' then
  local plan=continue_plan(envelope,w,sw,state,item,raw,started,now,partition,captured,last)
  if not plan then return reply('PREFLIGHT') end
  if mode=='prepare' then return {'PREPARED',captured,decimal(now)} end
  continue_write(plan,envelope,w)
  return {'APPLIED',plan.resultbytes}
end
local next={phase=state.phase,cur=state.cur,epoch=state.epoch,tok=state.tok,exp=state.exp,lease=state.lease}
local newraw=raw
local pointer=nil
local accountpointer=nil
local nextscav=nil
if kind=='claim' or kind=='renew' then
  local expiry=now+30000
  if expiry>TIME_MAX then return reply('PREFLIGHT') end
  local t=expiry
  local chars={}
  for i=10,1,-1 do chars[i]=alphabet:sub(t%32+1,t%32+1); t=math.floor(t/32) end
  local newlease=table.concat(chars)..w.entropy
  next.exp=expiry; next.tok=w.next_token; next.lease=newlease
  if kind=='claim' then next.epoch=epoch+1; next.cur=itemid; if not item.pt or item.pt==0 or item.pt>=now then item.pt=now end end
  item.leaseID=newlease
  nextscav=otherScav and math.min(otherScav,expiry) or expiry
elseif kind=='scavenge' then
  next.tok=''; next.exp=0; next.lease=''
  item.leaseID=nil; item.genID=item.genID+1; item.sc=(item.sc or 0)+1
  item.at=now; item.wt=now; item.eat=now
  item.pt=nil; item.rf=nil; item.rat=nil
  nextscav=otherScav
  if now>force then
    local earliest=otherReady and math.min(otherReady,now) or now
    pointer=earliest/1000
    accountpointer=otherAccount and math.min(otherAccount,pointer) or pointer
  end
elseif kind=='mark_started' then
  if started==0 then started=now end
end
if kind~='mark_started' then
  -- All item numbers were range-checked above to fit cjson's exact precision.
  local ok,encoded=pcall(cjson.encode,item)
  if not ok or #encoded>262144 then return reply('PREFLIGHT') end
  newraw=encoded
end
local result={state=next,item_sha1=redis.sha1hex(newraw),generation=item.genID,started_at_ms=started}
if w.finalizing then result.terminal=w.finalizing; if kind=='scavenge' then result.finalizing_at_ms=now end end
if fresh then
  result.result_version=2
  result.lineage=new_lineage(item,newraw,w.id,item.jobID or sw.job_id)
elseif last and last.result.lineage then
  result.result_version=2
  result.lineage=last.result.lineage
  result.lineage.current.sha1=result.item_sha1
  result.lineage.current.generation=result.generation
end
local resultbytes=resultjson(result)
local receiptbytes='{"v":1,"id":'..cjson.encode(w.id)..',"digest":'..cjson.encode(ARGV[2])..',"kind":'..cjson.encode(kind)..',"result":'..resultbytes..'}'
if mode=='prepare' then return {'PREPARED',captured,decimal(now)} end
-- FIRST WRITE. No expected decode/type/range failure remains below this point.
if kind=='claim' or kind=='renew' then
  redis.call('HSET',KEYS[2],itemid,newraw)
  redis.call('ZREM',KEYS[4],itemid)
  redis.call('ZADD',KEYS[6],next.exp,itemid)
  redis.call('ZADD',KEYS[5],nextscav,fn)
elseif kind=='scavenge' then
  redis.call('HSET',KEYS[2],itemid,newraw)
  redis.call('DEL',KEYS[12])
  redis.call('ZREM',KEYS[6],itemid)
  if nextscav then redis.call('ZADD',KEYS[5],nextscav,fn) else redis.call('ZREM',KEYS[5],fn) end
  redis.call('ZADD',KEYS[4],now,itemid)
  if pointer then
    redis.call('ZADD',KEYS[7],pointer,fn)
    redis.call('ZADD',KEYS[9],pointer,fn)
    redis.call('ZADD',KEYS[8],accountpointer,account)
  end
  redis.call('ZADD',KEYS[10],now,itemid)
  redis.call('ZADD',KEYS[11],now,itemid)
elseif kind=='mark_started' then
  redis.call('HSET',KEYS[13],'sat',decimal(started))
end
if owned=='main' then
  redis.call('HSET',KEYS[1],'phase',next.phase,'cur',next.cur,'epoch',decimal(next.epoch),'tok',next.tok,'exp',decimal(next.exp),'lease',next.lease,'last_op',w.id,'op:'..w.id,receiptbytes)
else
  redis.call('HSET',KEYS[1],'o:'..itemid,slot_json(next,w.id),'op:'..w.id,receiptbytes)
end
return {'APPLIED',resultbytes}
