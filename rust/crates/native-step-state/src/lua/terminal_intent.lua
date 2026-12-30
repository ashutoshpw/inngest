-- T1 only. Cleanup contents and topology are deliberately not admission here:
-- T3 must independently prove full bounded cleanup representability next increment.
terminal_catalog=function(e,m,w,sw)
  local t=m.terminal
  if w.expected.phase~='scheduled' or w.expected.exp==0 or type(t)~='table' or t.v~=1 or not str(t.payload,83886080) or not hex(t.sha256,64) or not integer(t.finished_at_ms,315532800000,TIME_MAX) then return false end
  local p=decode(t.payload,83886080)
  if not p or (p.v~=1 and p.v~=2) or p.finished_at_ms~=t.finished_at_ms or p.metadata_identifier~=sw.metadata.id or type(p.source)~='table' then return false end
  for _,f in ipairs({'source_payload','source_sha256','schedule_sha256'}) do if p.source[f]~=e.source[f] then return false end end
  if type(p.source.authority)~='table' or p.source.authority.kind~='schedule' or p.source.authority.outbox_id~=e.source.authority.outbox_id then return false end
  if p.v==2 then
    local projection=p.compact_projection
    local source=decode(e.source.source_payload,1048576)
    if type(p.source.run_id)~='table' or #p.source.run_id~=16 or type(e.source.run_id)~='table' or #e.source.run_id~=16 then return false end
    for i=1,16 do if p.source.run_id[i]~=e.source.run_id[i] then return false end end
    if p.completed_step_count~=0 or (p.status~='Completed' and p.status~='Failed' and p.status~='Cancelled') or
      not integer(p.finished_at_ms,315532800000,TIME_MAX) or not source or not integer(source.scheduled_at_ms,315532800000,TIME_MAX) or p.finished_at_ms<source.scheduled_at_ms or
      not str(p.finished_at,24) or not p.finished_at:match('^%d%d%d%d%-%d%d%-%d%dT%d%d:%d%d:%d%d%.%d%d%dZ$') or
      type(projection)~='table' or projection.v~=2 or projection.status~=p.status or projection.finished_at_ms~=p.finished_at_ms or
      type(source.identity)~='table' or projection.parent_run_id~=source.identity.runId or projection.parent_run_id~=w.identity.runId or
      type(source['function'])~='table' or not str(source['function'].slug,1024) or projection.function_slug~=source['function'].slug then return false end
  end
  w.terminal=t
  return true
end

terminal_snapshot=function(w)
  local fields={}
  for i,f in ipairs({'term','term_sha','fin_at','op:'..w.id}) do
    -- T1 writes only absent fields. Existing payload/receipt content cannot be
    -- overwritten, and no complete permanent hash enumeration is needed.
    local limit=({83886080,64,16,65536})[i]
    fields[i]=bounded_hget(KEYS[1],f,limit)
    if fields[i]==nil or fields[i]~=false then return nil end
  end
  return fields
end
terminal_plan=function(e,w,raw,item,started,last)
  if not w.terminal then return nil end
  local next={phase='finalizing',cur=w.expected.cur,epoch=w.expected.epoch,tok=w.expected.tok,exp=w.expected.exp,lease=w.expected.lease}
  local t={v=1,sha256=w.terminal.sha256,sha1=redis.sha1hex(w.terminal.payload),finished_at_ms=w.terminal.finished_at_ms}
  local result={state=next,item_sha1=redis.sha1hex(raw),generation=item.genID,started_at_ms=started,terminal=t}
  if last and last.result.lineage then result.result_version=2; result.lineage=last.result.lineage end
  if not validresult(result) then return nil end
  local resultbytes=resultjson(result)
  local receipt='{"v":1,"id":'..cjson.encode(w.id)..',"digest":'..cjson.encode(ARGV[2])..',"kind":"terminal_intent","result":'..resultbytes..'}'
  if #receipt>65536 then return nil end
  return {result=result,resultbytes=resultbytes,receipt=receipt}
end
terminal_matches=function(e,w,result)
  if not validresult(result) or not result.terminal or result.continuation~=nil then return false end
  local p=decode(e.prestate,1048576)
  if not p or p[1]~=3 or not str(p[5],262144) or type(p[12])~='table' or #p[12]~=4 then return false end
  for _,v in ipairs(p[12]) do if v~=false then return false end end
  local item=decode(p[5])
  local started=type(p[7])=='table' and started_ms(p[7][2])
  local last=p[4] and decode(p[4]) or nil
  if not item or not started then return false end
  local plan=terminal_plan(e,w,p[5],item,started,last)
  if not plan then return false end
  local a,b=plan.result,result
  if not same(a.state,b.state) or a.item_sha1~=b.item_sha1 or a.generation~=b.generation or a.started_at_ms~=b.started_at_ms or a.result_version~=b.result_version then return false end
  for _,f in ipairs({'v','sha256','sha1','finished_at_ms'}) do if a.terminal[f]~=b.terminal[f] then return false end end
  if not a.lineage then return b.lineage==nil end
  if not b.lineage then return false end
  local ac,bc=a.lineage.current,b.lineage.current
  for _,f in ipairs({'v','id','sha1','generation','kind','incoming','outgoing','job_id','provenance'}) do if ac[f]~=bc[f] then return false end end
  return true
end

-- Permanent terminal identity is never obsolete, unlike cur/item/metadata.
-- T3's later retention contract must explicitly coordinate any term removal.
terminal_record_matches=function(w)
  local t=w.terminal
  if not t then return false end
  return bounded_hget(KEYS[1],'term',83886080)==t.payload and bounded_hget(KEYS[1],'term_sha',64)==t.sha256 and bounded_hget(KEYS[1],'fin_at',16)==decimal(t.finished_at_ms)
end
