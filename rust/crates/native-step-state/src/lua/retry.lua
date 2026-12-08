-- Retry capture 6 and same-item requeue effect planning.
local retry_md_fields={'id','status','debugger','runType','version','rv','ctx','die','sid','sat','schat','hasAI','state_size','event_size','step_count','metadata_size'}
retry_catalog=function(e,w)
  if #KEYS~=23 then return false end
  local id=w.identity
  local fn,run,account=id.functionId,id.runId,id.accountId
  local backlog='fn:'..fn..(w.item_kind=='start' and ':start' or '')
  local extra={'{queue}:shadows','{queue}:backlogs','{queue}:backlog:sorted:'..backlog,'{queue}:shadow:sorted:'..fn,'{queue}:shadow:sorted','{queue}:accounts:shadows:sorted','{queue}:accounts:'..account..':shadows:sorted','{queue}:normalize:partition:'..fn..':sorted','{queue}:singleton-run:'..run,'{queue}:backlog:sorted:fn:'..fn}
  for i,k in ipairs(extra) do if KEYS[13+i]~=k or e.semantic.explicit_keys[13+i]~=k then return false end end
  return true
end
retry_snapshot=function(w)
  local expected={'hash','hash','zset','zset','zset','zset','zset','zset','string','zset'}
  local types,refusal={},false
  for j,t in ipairs(expected) do
    local i=13+j
    local actual=redis.call('TYPE',KEYS[i]).ok
    local expiry=redis.call('PEXPIRETIME',KEYS[i])
    types[j]={actual,decimal(expiry)}
    if actual~='none' and actual~=t then refusal='unsupported_key_type' end
    if expiry~=-1 and expiry~=-2 then refusal='unsupported_key_expiry' end
  end
  local function hget(i,f,max)
    if types[i-13][1]~='hash' and types[i-13][1]~='none' then return false end
    local value=bounded_hget(KEYS[i],f,max)
    if value==nil then refusal='capture_bound'; return false end
    return value
  end
  local function zscore(i,f)
    if types[i-13][1]~='zset' and types[i-13][1]~='none' then return false end
    return redis.call('ZSCORE',KEYS[i],f)
  end
  local function cardinality(i)
    local t=types[i-13][1]
    if t~='none' and t~='zset' then return false end
    return decimal(redis.call('ZCARD',KEYS[i]))
  end
  local function stringvalue(i)
    if types[i-13][1]~='string' then return false end
    if redis.call('STRLEN',KEYS[i])>65536 then refusal='capture_bound'; return false end
    return redis.call('GET',KEYS[i])
  end
  local md={}
  for i,f in ipairs(retry_md_fields) do
    local value=bounded_hget(KEYS[13],f,(f=='id' or f=='ctx') and 262144 or 128)
    if value==nil then refusal='capture_bound'; value=false end
    md[i]=value
  end
  local fn=w.identity.functionId
  local backlog='fn:'..fn..(w.item_kind=='start' and ':start' or '')
  local unsupported={hget(14,fn,65536),hget(15,backlog,65536),zscore(16,w.item_id),zscore(17,backlog),zscore(18,fn),zscore(19,w.identity.accountId),zscore(20,fn),zscore(21,backlog),stringvalue(22),zscore(23,w.item_id)}
  return {v=6,md=md,metadata_fields=decimal(redis.call('HLEN',KEYS[13])),unsupported=unsupported,unsupported_counts={cardinality(16),cardinality(17),cardinality(21),cardinality(23)},refusal=refusal},types
end

-- Calculate the complete mutation and receipt from immutable captured inputs.
retry_plan=function(e,w,sw)
  local r=w.retry
  local required={v=true,reason=true,requested_at_ms=true,prepared_at_ms=true,due_at_ms=true,old_attempt=true,next_attempt=true,old_generation=true,next_generation=true,negotiated_rv=true,requeue_raw=true}
  if not ol_fields(r,required) or r.v~=1 or (r.reason~='request' and r.reason~='step_error' and r.reason~='infrastructure') or not integer(r.requested_at_ms,1,TIME_MAX) or not integer(r.prepared_at_ms,315532800000,TIME_MAX-30000) or r.prepared_at_ms>=e.send_deadline_ms or r.prepared_at_ms<w.expected.exp-30000 or r.due_at_ms~=math.max(r.requested_at_ms,r.prepared_at_ms) or not str(r.requeue_raw,262144) then return nil end
  if not ol_absent(r.negotiated_rv) and (r.reason~='step_error' or not integer(r.negotiated_rv,-1,COUNTER)) then return nil end
  local p=decode(e.prestate,1048576)
  if not p or #p~=12 or p[1]~=6 or type(p[12])~='table' or p[12].v~=6 or p[5]~=w.raw then return nil end
  local x=p[12]
  if x.refusal~=false or x.metadata_fields~='16' or type(x.md)~='table' or #x.md~=16 or x.md[2]~='5' or x.md[12]=='1' or x.md[12]=='true' or type(x.unsupported)~='table' or #x.unsupported~=10 or type(x.unsupported_counts)~='table' or #x.unsupported_counts~=4 then return nil end
  for _,v in ipairs(x.unsupported) do if v~=false then return nil end end
  for _,v in ipairs(x.unsupported_counts) do if v~='0' then return nil end end
  local original=decode(w.raw); local replacement=decode(r.requeue_raw)
  if not original or not replacement or not queue_lexical(r.requeue_raw) or type(original.data)~='table' or type(replacement.data)~='table' or type(original.data.payload)~='table' or type(original.data.payload.edge)~='table' then return nil end
  local max=sw.source['function'].retries+1
  if not integer(max,1,21) or original.genID~=r.old_generation or r.next_generation~=r.old_generation+1 or not integer(r.next_generation,1,COUNTER) or original.data.atts~=r.old_attempt or r.next_attempt~=r.old_attempt+(r.reason=='infrastructure' and 0 or 1) or not integer(r.next_attempt,0,COUNTER) or (r.reason~='infrastructure' and r.next_attempt>=max) then return nil end
  original.genID=r.next_generation; original.data.atts=r.next_attempt; original.data.maxAtts=max
  if original.data.kind=='start' then original.data.payload.edge.incoming=sw.source['function'].step_id;original.data.payload.edge.outgoing='$trigger' end
  original.at=r.due_at_ms;original.wt=r.due_at_ms;original.eat=r.prepared_at_ms;original.leaseID=nil;original.pt=nil;original.rf=nil;original.rat=nil
  -- Match typed Go decoding and omitempty when comparing semantic fields.
  original.jobID=nil
  if original.sc==0 then original.sc=nil end
  if original.data.identifier.key=='' then original.data.identifier.key=nil end
  if original.data.metadata and next(original.data.metadata)==nil then original.data.metadata=nil end
  local function equivalent(a,b,depth)
    if depth>12 or type(a)~=type(b) then return false end
    if type(a)~='table' then return a==b end
    for k,v in pairs(a) do if not equivalent(v,b[k],depth+1) then return false end end
    for k,_ in pairs(b) do if a[k]==nil then return false end end
    return true
  end
  if not equivalent(original,replacement,0) then return nil end
  local started=type(p[7])=='table' and started_ms(p[7][2])
  if not started or started==0 then return nil end
  local last=p[4] and decode(p[4]) or nil
  if not last or not ol_receipt(last,last.id) or not same(last.result.state,w.expected) then return nil end
  local lineage
  if last.result.lineage and last.result.lineage.current~=cjson.null then
    lineage=last.result.lineage; lineage.current.sha1=redis.sha1hex(r.requeue_raw);lineage.current.generation=r.next_generation
    lineage.current.incoming=replacement.data.payload.edge.incoming;lineage.current.outgoing=replacement.data.payload.edge.outgoing
    if lineage.current.kind=='start' and lineage.current.incoming==sw.source['function'].step_id then lineage.current.provenance=w.id end
  else
    lineage=new_lineage(replacement,r.requeue_raw,w.id,sw.job_id)
  end
  local state={phase='scheduled',cur=w.item_id,epoch=w.expected.epoch,tok='',exp=0,lease=''}
  local result={state=state,item_sha1=redis.sha1hex(r.requeue_raw),generation=r.next_generation,started_at_ms=started,result_version=2,lineage=lineage}
  local resultbytes=resultjson(result)
  local receipt='{"v":1,"id":'..cjson.encode(w.id)..',"digest":'..cjson.encode(ARGV[2])..',"kind":"retry","result":'..resultbytes..'}'
  if #receipt>65536 or not ol_receipt(decode(receipt),w.id) then return nil end
  local function other(index,member)
    local h=p[10][index]; if type(h)~='table' or type(h[2])~='table' or h[1]~=#h[2] or h[1]>4 then return nil end
    for i=1,#h[2],2 do if h[2][i]~=member then local n=tonumber(h[2][i+1]);if not n or n<=0 or n>MAX then return nil end;return n end end
    return false
  end
  local otherready=other(1,w.item_id);local otherscav=other(2,w.item_id);local otheraccount=other(3,w.identity.functionId)
  if otherready==nil or otherscav==nil or otheraccount==nil then return nil end
  local earliest=otherready and math.min(otherready,r.due_at_ms) or r.due_at_ms
  local partition=decode(p[6]);if not partition then return nil end
  local force=partition.forceAtMS or 0;if force==cjson.null then force=0 end
  if not integer(force,-MAX,MAX) then return nil end
  local global=tonumber(p[8][4]);if not global then return nil end
  local pointer=(global~=earliest and r.prepared_at_ms>force) and earliest/1000 or nil
  local accountpointer=pointer and (otheraccount and math.min(otheraccount,pointer) or pointer) or nil
  local rv=tonumber(x.md[6]); if not integer(rv,-1,COUNTER) then return nil end
  local update=not ol_absent(r.negotiated_rv) and rv==-1
  local die=(x.md[8]=='1' or x.md[8]=='true') and '1' or '0'
  return {result=result,resultbytes=resultbytes,receipt=receipt,scav=otherscav,pointer=pointer,account=accountpointer,update=update,rv=update and decimal(r.negotiated_rv) or nil,die=die}
end
retry_write=function(plan,w)
  local r=w.retry
  if plan.update then redis.call('HSET',KEYS[13],'rv',plan.rv,'die',plan.die) end
  redis.call('HSET',KEYS[2],w.item_id,r.requeue_raw);redis.call('DEL',KEYS[12]);redis.call('ZREM',KEYS[4],w.item_id);redis.call('ZREM',KEYS[6],w.item_id)
  if plan.scav then redis.call('ZADD',KEYS[5],plan.scav,w.identity.functionId) else redis.call('ZREM',KEYS[5],w.identity.functionId) end
  redis.call('ZADD',KEYS[4],r.due_at_ms,w.item_id)
  if plan.pointer then redis.call('ZADD',KEYS[7],plan.pointer,w.identity.functionId);redis.call('ZADD',KEYS[9],plan.pointer,w.identity.functionId);redis.call('ZADD',KEYS[8],plan.account,w.identity.accountId) end
  redis.call('ZADD',KEYS[10],r.due_at_ms,w.item_id);redis.call('ZADD',KEYS[11],r.due_at_ms,w.item_id)
  local state=plan.result.state
  if w.owned=='main' then
    redis.call('HSET',KEYS[1],'phase',state.phase,'cur',state.cur,'epoch',decimal(state.epoch),'tok','','exp','0','lease','','last_op',w.id)
  else
    -- Go Requeue: only this item goes back to the queue, unleased.
    redis.call('HSET',KEYS[1],'o:'..w.item_id,slot_json(state,w.id))
  end
  redis.call('HSET',KEYS[1],'op:'..w.id,plan.receipt)
end
retry_matches=function(e,w,sw,result)
  local plan=retry_plan(e,w,sw); if not plan or not validresult(result) then return false end
  local a,b=plan.result,result
  if not same(a.state,b.state) or a.item_sha1~=b.item_sha1 or a.generation~=b.generation or a.started_at_ms~=b.started_at_ms or not b.lineage or not b.lineage.current then return false end
  local ac,bc=a.lineage.current,b.lineage.current
  for _,f in ipairs({'v','id','sha1','generation','kind','incoming','outgoing','job_id','provenance'}) do if ac[f]~=bc[f] then return false end end
  return true
end
