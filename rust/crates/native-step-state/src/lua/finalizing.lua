-- Explicit finalizing ownership shares the ordinary Go claim/renew/scavenge
-- writer. This mode carries terminal DATA, never permission to call the SDK.
local function same_source(a,b)
  if type(a)~='table' or type(b)~='table' or type(a.authority)~='table' or type(b.authority)~='table' or a.authority.kind~='schedule' or b.authority.kind~='schedule' or a.authority.outbox_id~=b.authority.outbox_id then return false end
  for _,f in ipairs({'source_payload','source_sha256','schedule_sha256'}) do if a[f]~=b[f] then return false end end
  if type(a.run_id)~='table' or type(b.run_id)~='table' or #a.run_id~=16 or #b.run_id~=16 then return false end
  for i=1,16 do if a.run_id[i]~=b.run_id[i] then return false end end
  return true
end
local function same_terminal(a,b)
  if type(a)~='table' or type(b)~='table' then return false end
  for _,f in ipairs({'v','sha256','sha1','finished_at_ms'}) do if a[f]~=b[f] then return false end end
  return true
end
finalizing_catalog=function(e,m,w,sw)
  if m.finalizing==nil then return e.kind~='finalize_cleanup' and m.cleanup==nil and w.expected.phase=='scheduled' end
  local t=m.finalizing
  if w.expected.phase~='finalizing' or (e.kind~='claim' and e.kind~='renew' and e.kind~='scavenge' and e.kind~='finalize_cleanup') or not ol_fields(t,{v=true,sha256=true,sha1=true,finished_at_ms=true}) or t.v~=1 or not hex(t.sha256,64) or not hex(t.sha1,40) or not integer(t.finished_at_ms,315532800000,TIME_MAX) or m.terminal~=nil or m.continuation~=nil then return false end
  w.finalizing=t;w.source_facts=e.source;w.metadata_id=sw.metadata.id;w.events=sw.events
  if e.kind~='finalize_cleanup' then return m.cleanup==nil and #KEYS==13 end
  local c=m.cleanup
  if type(c)~='table' or c.v~=1 or not str(c.binding,4096) or not hex(c.sha256,64) or w.expected.exp==0 or #KEYS~=37 then return false end
  local b=decode(c.binding,4096)
  if not b or not ol_fields(b,{v=true,parent_run_id=true,parent_outbox_id=true,source_sha256=true,schedule_sha256=true,terminal_sha256=true,finished_at_ms=true,receipt_rowid=true,evidence_sha256=true}) or b.v~=1 or b.parent_run_id~=w.identity.runId or b.parent_outbox_id~=e.source.authority.outbox_id or b.source_sha256~=e.source.source_sha256 or b.schedule_sha256~=e.source.schedule_sha256 or b.terminal_sha256~=t.sha256 or b.finished_at_ms~=t.finished_at_ms or not integer(b.receipt_rowid,1,MAX) or not hex(b.evidence_sha256,64) then return false end
  local canonical='{"v":1,"parent_run_id":'..cjson.encode(b.parent_run_id)..',"parent_outbox_id":'..decimal(b.parent_outbox_id)..',"source_sha256":'..cjson.encode(b.source_sha256)..',"schedule_sha256":'..cjson.encode(b.schedule_sha256)..',"terminal_sha256":'..cjson.encode(b.terminal_sha256)..',"finished_at_ms":'..decimal(b.finished_at_ms)..',"receipt_rowid":'..decimal(b.receipt_rowid)..',"evidence_sha256":'..cjson.encode(b.evidence_sha256)..'}'
  if c.binding~=canonical then return false end
  w.cleanup=c
  local run,fn,account=w.identity.runId,w.identity.functionId,w.identity.accountId
  local tag='{estate:'..run..'}'
  local backlog='fn:'..fn..(w.item_kind=='start' and ':start' or '')
  local md=decode(sw.metadata.id)
  if not md or not str(md.key,65536) then return false end
  local extra={tag..':bulk-events:'..fn..':'..run,tag..':actions:'..fn..':'..run,tag..':inputs:'..fn..':'..run,tag..':stack:'..run,tag..':pending:'..fn..':'..run,tag..':defers-meta:'..fn..':'..run,tag..':defers-input:'..fn..':'..run,tag..':defers-control-meta:'..fn..':'..run,'{queue}:queue:seen:'..w.item_id,'{queue}:queue:status:'..fn..':in-progress','{queue}:shadows','{queue}:backlogs','{queue}:backlog:sorted:'..backlog,'{queue}:shadow:sorted:'..fn,'{queue}:shadow:sorted','{queue}:accounts:shadows:sorted','{queue}:accounts:'..account..':shadows:sorted','{queue}:normalize:partition:'..fn..':sorted','{queue}:singleton-run:'..run,'{queue}:backlog:sorted:fn:'..fn,'{estate:'..account..'}:key:'..md.key,tag..':events:'..fn..':'..run,'{queue}:queue:status:'..fn..':start','{estate}:pr:'..run}
  for i,k in ipairs(extra) do if KEYS[13+i]~=k or e.semantic.explicit_keys[13+i]~=k then return false end end
  return true
end
finalizing_record_matches=function(w)
  local t=w.finalizing
  if not t then return false end
  local raw=bounded_hget(KEYS[1],'term',83886080)
  if not raw or redis.sha1hex(raw)~=t.sha1 or bounded_hget(KEYS[1],'term_sha',64)~=t.sha256 or bounded_hget(KEYS[1],'fin_at',16)~=decimal(t.finished_at_ms) then return false end
  local p=decode(raw,83886080)
  if not p or (p.v~=1 and p.v~=2) or p.metadata_identifier~=w.metadata_id or p.finished_at_ms~=t.finished_at_ms or not same_source(p.source,w.source_facts) then return false end
  if p.v==1 then return true end
  -- V2 is read only here: terminal-intent writers still admit V1 exclusively.
  -- Rust validates the compact projection's full canonical contents before a
  -- candidate reaches this script. Lua binds its version and shared header to
  -- the exact opaque bytes/digest being recovered.
  local compact=p.compact_projection
  return type(compact)=='table' and compact.v==2 and compact.status==p.status and compact.finished_at_ms==p.finished_at_ms and compact.parent_run_id==w.identity.runId
end
finalizing_snapshot=function(w)
  if not finalizing_record_matches(w) then return nil end
  local terminal={bounded_hget(KEYS[1],'term',83886080),bounded_hget(KEYS[1],'term_sha',64),bounded_hget(KEYS[1],'fin_at',16),bounded_hget(KEYS[1],'op:'..w.id,65536)}
  if terminal[4]~=false then return nil end
  if w.kind~='finalize_cleanup' then return terminal end
  local expected={'string','hash','hash','list','set','hash','hash','hash','string','zset','hash','hash','zset','zset','zset','zset','zset','zset','string','zset','string','list','zset','set'}
  local types={}
  for j,t in ipairs(expected) do
    local i=j+13;local actual=redis.call('TYPE',KEYS[i]).ok;local expiry=redis.call('PEXPIRETIME',KEYS[i])
    if actual~='none' and actual~=t then return nil end
    if i>=23 and i~=32 and expiry~=-1 and expiry~=-2 then return nil end
    types[j]={actual,decimal(expiry)}
  end
  -- Fresh source excludes adopted idempotency, legacy events and pauses. No
  -- generalized sweep, dynamic singleton key access or defer publication.
  -- Pending steps (18) are legal: a request of a parallel batch can fail while
  -- others are outstanding; checked against the run index below.
  for _,i in ipairs({19,20,21,32,34,35,37}) do if redis.call('EXISTS',KEYS[i])~=0 then return nil end end
  local budget=34603008
  local function consume(n) budget=budget-n;return budget>=0 end
  local function content(i,t)
    local actual=redis.call('TYPE',KEYS[i]).ok
    if actual=='none' then return false end
    if actual~=t then return nil end
    if t=='string' then
      if not consume(redis.call('STRLEN',KEYS[i])) then return nil end
      return redis.call('GET',KEYS[i])
    end
    local count=redis.call(t=='hash' and 'HLEN' or (t=='list' and 'LLEN' or 'SCARD'),KEYS[i])
    if count>10000 then return nil end
    local rows={}
    if t=='hash' then
      local fields=redis.call('HKEYS',KEYS[i]);table.sort(fields)
      for _,field in ipairs(fields) do
        if #field>1024 or not consume(#field+redis.call('HSTRLEN',KEYS[i],field)) then return nil end
        rows[#rows+1]={field,redis.call('HGET',KEYS[i],field)}
      end
    elseif t=='list' then
      -- Redis has no length-only list-member primitive. Bound cardinality first,
      -- then read one existing-profile opcode at a time, never decompress a list
      -- based on MEMORY estimates or depend on a server compression version.
      for n=0,count-1 do local v=redis.call('LINDEX',KEYS[i],n);if #v>1024 or not consume(#v) then return nil end;rows[#rows+1]=v end
    else
      rows=redis.call('SMEMBERS',KEYS[i]);table.sort(rows)
      for _,v in ipairs(rows) do if #v>1024 or not consume(#v) then return nil end end
    end
    return {count,rows}
  end
  local state={}
  for n,i in ipairs({14,13,15,16,17,18,19,20,21}) do
    local t=redis.call('TYPE',KEYS[i]).ok
    local v=content(i,({'string','hash','hash','hash','list','set','hash','hash','hash'})[n])
    if v==nil then return nil end
    state[n]={t,decimal(redis.call('PEXPIRETIME',KEYS[i])),v}
  end
  -- These immutable bytes remain source-owned even after many saved steps.
  if state[1][3]~=w.events or bounded_hget(KEYS[13],'id',262144)~=w.metadata_id then return nil end
  local function z(i,m)return redis.call('ZSCORE',KEYS[i],m)end
  local function stringvalue(i)
    if redis.call('TYPE',KEYS[i]).ok=='none' then return false end
    if redis.call('STRLEN',KEYS[i])>65536 then return nil end
    return redis.call('GET',KEYS[i])
  end
  local fn,account=w.identity.functionId,w.identity.accountId
  local backlog='fn:'..fn..(w.item_kind=='start' and ':start' or '')
  local seen=stringvalue(22);if seen==nil then return nil end
  local shadow=bounded_hget(KEYS[24],fn,65536);local back=bounded_hget(KEYS[25],backlog,65536)
  if shadow==nil or back==nil then return nil end
  local unsupported={shadow,back,z(26,w.item_id),z(27,backlog),z(28,fn),z(29,account),z(30,fn),z(31,backlog),stringvalue(32),z(33,w.item_id)}
  for _,v in ipairs(unsupported) do if v~=false then return nil end end
  local counts={}
  for _,i in ipairs({26,27,31,33}) do local n=redis.call('ZCARD',KEYS[i]);if n~=0 then return nil end;counts[#counts+1]=decimal(n) end
  local heads={}
  for _,i in ipairs({4,6,9}) do local rows=redis.call('ZRANGE',KEYS[i],0,1,'WITHSCORES');for _,v in ipairs(rows) do if #v>128 then return nil end end;heads[#heads+1]={#rows,rows} end
  local count=redis.call('ZCARD',KEYS[10])
  if count<1 or count>1000 then return nil end
  local rows=redis.call('ZRANGE',KEYS[10],0,-1,'WITHSCORES')
  for _,v in ipairs(rows) do if #v>128 then return nil end end
  local found=false
  for i=1,#rows,2 do
    if rows[i]==w.item_id then found=true
    else
      -- Only real items of this run (the rest of a parallel batch) may remain.
      local other=redis.call('HSTRLEN',KEYS[2],rows[i])<=262144 and decode(redis.call('HGET',KEYS[2],rows[i]))
      if not other or type(other.data)~='table' or type(other.data.identifier)~='table' or other.data.identifier.runID~=w.identity.runId then return nil end
    end
  end
  if not found then return nil end
  -- Alone, pending work is only explained by the current planned step itself.
  if count==1 and redis.call('EXISTS',KEYS[18])~=0 then
    local item=decode(redis.call('HGET',KEYS[2],w.item_id))
    local gen=item and item.data and item.data.payload and item.data.payload.edge and item.data.payload.edge.gen
    if type(gen)~='string' or redis.call('SISMEMBER',KEYS[18],gen)~=1 then return nil end
  end
  local queue={seen,z(23,w.item_id),shadow,back,unsupported[3],unsupported[4],unsupported[5],unsupported[6],unsupported[7],unsupported[8],unsupported[9],unsupported[10],counts,heads,{#rows,rows},false,false,z(36,w.item_id),false}
  -- Opposite status membership would otherwise survive ACK with an orphan.
  if (w.item_kind=='start' and queue[2]~=false) or (w.item_kind~='start' and queue[18]~=false) then return nil end
  return {terminal,state,queue},types
end
cleanup_plan=function(e,w,sw,state,item,raw,started,partition,captured)
  local p=decode(captured,77594624)
  if not p or p[1]~=5 or type(p[12])~='table' or #p[12]~=3 or not w.cleanup then return nil end
  local function score(s) local n=tonumber(s);if not n or n~=n or n<=0 or n>MAX then return nil end;return n end
  local global,accountpart,account=score(p[8][4]),score(p[8][6]),score(p[8][5])
  local function without(head,member)
    local earliest=false
    for i=1,#head[2],2 do local n=score(head[2][i+1]);if not n then return nil end;if head[2][i]~=member and not earliest then earliest=n end end
    return earliest
  end
  local ready,scav,acct=without(p[10][1],w.item_id),without(p[10][2],w.item_id),without(p[10][3],w.identity.functionId)
  if not global or not accountpart or not account or ready==nil or scav==nil or acct==nil then return nil end
  local plan=owned_dequeue_plan(p,w,partition,global,accountpart,account,ready,scav,acct)
  if not plan then return nil end
  local next={phase='finished',cur='',epoch=state.epoch,tok='',exp=0,lease=''}
  local result={state=next,item_sha1=cjson.null,generation=cjson.null,started_at_ms=started,result_version=2,lineage={v=1,current=cjson.null},terminal=w.finalizing,cleanup={v=1,binding_sha256=w.cleanup.sha256,binding_sha1=redis.sha1hex(w.cleanup.binding)}}
  local resultbytes=resultjson(result)
  local receipt='{"v":1,"id":'..cjson.encode(w.id)..',"digest":'..cjson.encode(ARGV[2])..',"kind":"finalize_cleanup","result":'..resultbytes..'}'
  if #receipt>65536 or not ol_receipt(decode(receipt),w.id) then return nil end
  plan.result=result;plan.resultbytes=resultbytes;plan.receipt=receipt
  plan.siblings={}
  local members=p[12][3][15]
  if type(members)~='table' or type(members[2])~='table' then return nil end
  for i=1,#members[2],2 do if members[2][i]~=w.item_id then plan.siblings[#plan.siblings+1]=members[2][i] end end
  plan.state_keys={KEYS[14],KEYS[13],KEYS[15],KEYS[16],KEYS[17],KEYS[18],KEYS[19],KEYS[20],KEYS[21]}
  return plan
end
cleanup_write=function(plan,w)
  -- FIRST T3 WRITE. All state/type/expiry/content/queue plans, terminal/source
  -- equality, arithmetic and result/receipt/partition encoding precede this DEL.
  redis.call('DEL',unpack(plan.state_keys))
  -- Other items of a parallel batch, queued or leased, end with their run
  -- (Go: the run's queue items are dequeued when it finishes). A sibling still
  -- executing finds its item and lease gone and does nothing.
  for _,id in ipairs(plan.siblings) do
    redis.call('HDEL',KEYS[2],id)
    redis.call('HDEL',KEYS[1],'o:'..id)
    redis.call('ZREM',KEYS[4],id)
    redis.call('ZREM',KEYS[6],id)
    redis.call('ZREM',KEYS[10],id)
    redis.call('ZREM',KEYS[23],id)
  end
  owned_dequeue_write(plan,w,22)
  if #plan.siblings>0 then
    local head=redis.call('ZRANGE',KEYS[6],0,0,'WITHSCORES')
    if #head==2 then redis.call('ZADD',KEYS[5],head[2],w.identity.functionId) else redis.call('ZREM',KEYS[5],w.identity.functionId) end
  end
  redis.call('HSET',KEYS[1],'phase','finished','cur','','tok','','exp','0','lease','','last_op',w.id)
  -- Permanent bytes, original schedule hashes and terminal digest/time survive.
  redis.call('HSET',KEYS[1],'op:'..w.id,plan.receipt)
end
cleanup_matches=function(e,w,result)
  if not validresult(result) or not result.cleanup or not same_terminal(result.terminal,w.finalizing) then return false end
  local p=decode(e.prestate,77594624)
  local item=p and decode(p[5]);local partition=p and decode(p[6]);local started=p and type(p[7])=='table' and started_ms(p[7][2])
  if not item or not partition or not started then return false end
  local plan=cleanup_plan(e,w,nil,w.expected,item,p[5],started,partition,e.prestate)
  if not plan then return false end
  local a=plan.result
  return same(result.state,a.state) and result.item_sha1==cjson.null and result.generation==cjson.null and result.started_at_ms==a.started_at_ms and result.result_version==2 and result.lineage and result.lineage.current==cjson.null and result.cleanup.v==1 and result.cleanup.binding_sha256==a.cleanup.binding_sha256 and result.cleanup.binding_sha1==a.cleanup.binding_sha1
end
