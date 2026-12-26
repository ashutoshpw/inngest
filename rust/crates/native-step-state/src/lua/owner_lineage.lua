-- One versioned A/B lineage contract. Original schedule hashes stay in the
-- permanent record; operation receipts alone describe current queue work.
local function ol_integer(n,a,b) return type(n)=='number' and n==n and n>=a and n<=b and math.floor(n)==n end
local function ol_hex(s,n) return type(s)=='string' and #s==n and s:match('^[a-f0-9]+$')~=nil end
local function ol_uuid(s) return type(s)=='string' and #s==36 and s:sub(9,9)=='-' and s:sub(14,14)=='-' and s:sub(19,19)=='-' and s:sub(24,24)=='-' and ol_hex(s:gsub('-',''),32) and s~='00000000-0000-0000-0000-000000000000' end
local function ol_itemid(s) return type(s)=='string' and #s>0 and #s<=13 and s:match('^[a-z0-9]+$')~=nil end
local function ol_absent(v) return v==nil or v==cjson.null end
local function ol_decode(s)
  if type(s)~='string' or #s>65536 then return nil end
  local ok,v=pcall(cjson.decode,s); if ok and type(v)=='table' then return v end
end
local function ol_fields(t,required,optional)
  if type(t)~='table' then return false end
  local count=0
  for k,_ in pairs(t) do count=count+1; if count>16 or (not required[k] and not (optional and optional[k])) then return false end end
  for k,_ in pairs(required) do if t[k]==nil then return false end end
  return true
end
local function ol_state(s)
  if not ol_fields(s,{phase=true,cur=true,epoch=true,tok=true,exp=true,lease=true}) or not ol_integer(s.epoch,0,9007199254740991) or not ol_integer(s.exp,0,4102444800000) or type(s.tok)~='string' or type(s.lease)~='string' or (s.phase~='scheduled' and s.phase~='finalizing' and s.phase~='blocked' and s.phase~='finished') then return false end
  if not ol_itemid(s.cur) and not ((s.phase=='blocked' or s.phase=='finished') and s.cur=='' and s.exp==0) then return false end
  if s.exp==0 then return s.tok=='' and s.lease=='' end
  if not ol_uuid(s.tok) or #s.lease~=26 or not s.lease:match('^[0-7][0-9A-HJKMNP-TV-Z]+$') then return false end
  local t,a=0,'0123456789ABCDEFGHJKMNPQRSTVWXYZ'
  for i=1,10 do t=t*32+a:find(s.lease:sub(i,i),1,true)-1 end
  return t==s.exp
end
local function ol_same(a,b) return a.phase==b.phase and a.cur==b.cur and a.epoch==b.epoch and a.tok==b.tok and a.exp==b.exp and a.lease==b.lease end
local function ol_current(c)
  return ol_fields(c,{v=true,id=true,sha1=true,generation=true,kind=true,incoming=true,outgoing=true,job_id=true,provenance=true}) and c.v==1 and ol_itemid(c.id) and ol_hex(c.sha1,40) and ol_integer(c.generation,1,2147483647) and (c.kind=='start' or c.kind=='edge' or c.kind=='edge-error') and type(c.incoming)=='string' and #c.incoming>0 and #c.incoming<=65536 and type(c.outgoing)=='string' and #c.outgoing<=65536 and type(c.job_id)=='string' and #c.job_id<=131072 and ol_uuid(c.provenance)
end
local function ol_result(r)
  if not ol_fields(r,{state=true,item_sha1=true,generation=true,started_at_ms=true},{result_version=true,lineage=true,continuation=true,terminal=true,cleanup=true,finalizing_at_ms=true}) or not ol_state(r.state) or r.state.epoch==0 or not (r.started_at_ms==0 or ol_integer(r.started_at_ms,315532800000,4102444800000)) then return false end
  if not ol_absent(r.terminal) then
    local t=r.terminal
    if not ol_fields(t,{v=true,sha256=true,sha1=true,finished_at_ms=true}) or t.v~=1 or not ol_hex(t.sha256,64) or not ol_hex(t.sha1,40) or not ol_integer(t.finished_at_ms,315532800000,4102444800000) or (r.state.phase~='finalizing' and r.state.phase~='finished') or not ol_absent(r.continuation) then return false end
  elseif r.state.phase=='finalizing' then return false end
  if r.finalizing_at_ms~=nil and (r.state.phase~='finalizing' or r.state.exp~=0 or not ol_integer(r.finalizing_at_ms,315532800000,4102444770000)) then return false end
  if not ol_absent(r.cleanup) then
    local c=r.cleanup
    if not ol_fields(c,{v=true,binding_sha256=true,binding_sha1=true}) or c.v~=1 or not ol_hex(c.binding_sha256,64) or not ol_hex(c.binding_sha1,40) or r.state.phase~='finished' or r.state.exp~=0 or r.state.cur~='' or ol_absent(r.terminal) then return false end
  elseif r.state.phase=='finished' then return false end
  local empty=r.state.cur==''
  if empty then
    if r.item_sha1~=cjson.null or r.generation~=cjson.null then return false end
  elseif not ol_hex(r.item_sha1,40) or not ol_integer(r.generation,1,2147483647) then return false end
  if ol_absent(r.lineage) then return not empty and ol_absent(r.result_version) and ol_absent(r.continuation) end
  local l=r.lineage
  if r.result_version~=2 or not ol_fields(l,{v=true,current=true}) or l.v~=1 then return false end
  if empty then if l.current~=cjson.null then return false end
  elseif not ol_current(l.current) or l.current.id~=r.state.cur or l.current.sha1~=r.item_sha1 or l.current.generation~=r.generation then return false end
  local c=r.continuation
  if not ol_absent(c) then
    if not ol_fields(c,{v=true,save=true,has_pending=true,successor=true,blocked_reason=true,go_effects=true}) or type(c.go_effects)~='boolean' or (c.v~=1 and c.v~=2 and c.v~=3) or (type(c.has_pending)~='boolean' and not (c.has_pending==cjson.null and c.save=='not_applied' and c.successor=='not_applied')) or (c.save~='new' and c.save~='same' and c.save~='different' and c.save~='not_applied') or (c.successor~='new' and c.successor~='preserved' and c.successor~='none' and c.successor~='not_applied' and c.successor~='pending' and c.successor~='planned') then return false end
    if c.successor~='not_applied' and (c.v==3)~=(c.successor=='planned') then return false end
    -- Save/pending/effect modes are closed by the writer, not independent flags.
    -- In particular error duplicates never discover, even on a seen collision.
    if (c.save=='not_applied')~=(c.has_pending==cjson.null) or (c.save=='different' and c.has_pending~=false) then return false end
    if c.go_effects~=(c.successor~='not_applied') or (c.save=='not_applied' and c.successor~='not_applied') or (c.v==2 and c.save=='different' and c.successor~='not_applied') then return false end
    -- Even a duplicate ACK without a current successor requires a started run.
    -- Unstarted refusals above the effect boundary retain their leased predecessor.
    if c.go_effects and not ol_integer(r.started_at_ms,315532800000,4102444800000) then return false end
    if c.successor=='none' then return c.go_effects and c.has_pending==false and empty and r.state.phase=='blocked' and c.blocked_reason=='duplicate_no_viable_successor' and c.save~='not_applied' end
    if c.successor=='not_applied' then return not c.go_effects and r.state.exp>0 and r.state.phase=='blocked' and not empty and type(c.blocked_reason)=='string' and #c.blocked_reason>0 end
    -- A released predecessor: a batch was planned, or its steps are pending.
    if c.successor=='pending' or c.successor=='planned' then return c.go_effects and r.state.phase=='scheduled' and not empty and r.state.exp==0 and ol_absent(c.blocked_reason) and type(c.has_pending)=='boolean' and (c.successor=='planned' or c.has_pending) end
    if not c.go_effects or r.state.phase~='scheduled' or empty or r.state.exp~=0 or c.has_pending or not ol_absent(c.blocked_reason) then return false end
    -- Successful handoffs own a successor; blocked results above may retain
    -- an opposite-kind predecessor or no current item. Never cross their modes.
    if (c.v==1 and l.current.kind~='edge') or (c.v==2 and l.current.kind~='edge-error') then return false end
  end
  return not empty or (r.state.phase=='finished' and not ol_absent(r.cleanup))
end
local function ol_receipt(r,id)
  if not ol_fields(r,{v=true,id=true,digest=true,kind=true,result=true}) or r.v~=1 or r.id~=id or not ol_uuid(id) or not ol_hex(r.digest,64) or not ol_result(r.result) then return false end
  if r.kind=='scavenge' and r.result.state.phase=='finalizing' then if ol_absent(r.result.finalizing_at_ms) then return false end
  elseif r.result.finalizing_at_ms~=nil then return false end
  if r.kind=='terminal_intent' then return not ol_absent(r.result.terminal) and r.result.state.phase=='finalizing' end
  if r.kind=='finalize_cleanup' then return r.result.state.phase=='finished' and not ol_absent(r.result.cleanup) end
  if not ol_absent(r.result.cleanup) then return false end
  if not ol_absent(r.result.terminal) and (r.result.state.phase~='finalizing' or (r.kind~='claim' and r.kind~='renew' and r.kind~='scavenge')) then return false end
  if r.kind=='continue' then return r.result.result_version==2 and not ol_absent(r.result.continuation) end
  if r.kind=='retry' then return r.result.result_version==2 and r.result.state.phase=='scheduled' and r.result.state.exp==0 and not ol_absent(r.result.lineage) and ol_absent(r.result.continuation) end
  if r.kind~='claim' and r.kind~='renew' and r.kind~='scavenge' and r.kind~='mark_started' then return false end
  return (r.result.state.phase=='scheduled' or r.result.state.phase=='finalizing') and ((r.kind=='scavenge' and r.result.state.exp==0) or (r.kind~='scavenge' and r.result.state.exp>0)) and r.result.state.cur~='' and ol_absent(r.result.continuation) and (r.kind~='mark_started' or r.result.started_at_ms>0)
end
local function ol_read(key,id)
  if not ol_uuid(id) or redis.call('HSTRLEN',key,'op:'..id)>65536 then return nil end
  local r=ol_decode(redis.call('HGET',key,'op:'..id)); if ol_receipt(r,id) then return r end
end
local function ol_record(key,initial,state,lastid)
  if not ol_state(state) then return nil end
  if state.phase~='finalizing' and state.phase~='finished' then
    for _,field in ipairs({'term','term_sha','fin_at'}) do if redis.call('HEXISTS',key,field)~=0 then return nil end end
  end
  if state.epoch==0 then
    if state.phase~='scheduled' or state.cur~=initial or state.exp~=0 or (lastid and lastid~='') then return nil end
    return true
  end
  local last=ol_read(key,lastid)
  if not last or not ol_same(last.result.state,state) then return nil end
  if state.phase=='finalizing' or state.phase=='finished' then
    local t=last.result.terminal
    if not t or redis.call('HSTRLEN',key,'term')>83886080 or redis.call('HSTRLEN',key,'term_sha')~=64 or redis.call('HSTRLEN',key,'fin_at')>16 then return nil end
    local term=redis.call('HGET',key,'term')
    if not term or redis.sha1hex(term)~=t.sha1 or redis.call('HGET',key,'term_sha')~=t.sha256 or redis.call('HGET',key,'fin_at')~=string.format('%.0f',t.finished_at_ms) then return nil end
  end
  if state.phase=='finished' then return last.kind=='finalize_cleanup' and last or nil end
  if state.exp==0 and last.kind~='scavenge' and last.kind~='continue' and last.kind~='retry' then return nil end
  if state.exp>0 and last.kind=='scavenge' then return nil end
  if ol_absent(last.result.lineage) then if state.cur~=initial then return nil end; return last end
  local cur=last.result.lineage.current
  if cur==cjson.null then return state.cur=='' and last.kind=='continue' and last or nil end
  -- A no-effects refusal may retain the original predecessor. Its hash/edge
  -- still come from the actual item and its prior committed provenance.
  local origin=ol_read(key,cur.provenance)
  if not origin then return nil end
  if cur.id==initial and origin.kind~='continue' and origin.kind~='retry' then
    if cur.kind=='start' and cur.incoming=='$trigger' and cur.outgoing=='' then return last end
    return nil
  end
  -- A claim of another item of a parallel batch starts that item's lineage.
  if (origin.kind~='continue' and origin.kind~='retry' and origin.kind~='claim') or ol_absent(origin.result.lineage) or not ol_current(origin.result.lineage.current) then return nil end
  local a=origin.result.lineage.current
  for _,f in ipairs({'id','kind','incoming','outgoing','job_id','provenance'}) do if a[f]~=cur[f] then return nil end end
  return last
end
