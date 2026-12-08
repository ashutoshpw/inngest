-- Independent read-only classifier: never invokes the ownership writer.
local e,w,sw=load_catalog()
if not e or ARGV[3]~='inspect' then return reply('UNCERTAIN') end
local r=permanent(w,sw)
if not r then return reply('UNCERTAIN') end
local now=clock_ms()
if not now then return reply('UNCERTAIN') end
local state,mode=nil,'main'
if w.kind~='terminal_intent' and w.kind~='finalize_cleanup' and not w.finalizing then
  state,mode=item_state(r,sw,w.item_id)
  if not state then return reply('UNCERTAIN') end
end
local raw=bounded_hget(KEYS[1],'op:'..w.id,65536)
if raw==nil then return reply('UNCERTAIN') end
if raw then
  local receipt=decode(raw)
  if not validreceipt(receipt,w.id) or not operation_result_matches(e,w,receipt.result) or receipt.kind~=e.kind or receipt.digest~=ARGV[2] then return reply('UNCERTAIN') end
  if w.kind=='terminal_intent' and not terminal_record_matches(w) then return reply('UNCERTAIN') end
  if w.finalizing and not finalizing_record_matches(w) then return reply('UNCERTAIN') end
  if w.kind=='finalize_cleanup' then local finished=live_state(r,sw);if not finished or finished.phase~='finished' then return reply('UNCERTAIN') end end
  if state and mode=='main' and receipt.result.state.epoch>state.epoch then return reply('UNCERTAIN') end
  return {'PROVEN',resultjson(receipt.result),decimal(now)}
end
-- A missing terminal receipt is never negative-effect authority, even if a
-- snapshot happens to match. After its immutable deadline it remains unresolved.
if (w.kind=='terminal_intent' or w.finalizing) and now>=e.send_deadline_ms then return reply('UNCERTAIN') end
state=state or (w.kind=='terminal_intent' and item_state(r,sw,w.item_id)) or live_state(r,sw)
if not state then return reply('UNCERTAIN') end
local current=snapshot(w)
if not current or current~=e.prestate then return reply('UNCERTAIN') end
if now<e.send_deadline_ms then return {'WAIT',decimal(e.send_deadline_ms)} end
return {'UNCHANGED_EXPIRED',decimal(now)}
