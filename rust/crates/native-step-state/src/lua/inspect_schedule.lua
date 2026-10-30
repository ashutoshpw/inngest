-- A-only recovery inspection. EVAL_RO enforces this script's no-write boundary.
-- Input is a host-validated PreparedScheduleV1; key identities are checked again.
local function reply(code) return {code} end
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
local MAX=9007199254740991

local COUNTER=2147483647
local TIME_MIN=315532800000
local TIME_MAX=4102444800000

if #KEYS~=11 or #ARGV~=3 or #ARGV[1]>2097152 or not hex(ARGV[2],64) then return reply('UNCERTAIN') end
local w=decode(ARGV[1])
if not w or (w.v~=1 and w.v~=2) or w.effect_format~=1 or (w.v==1 and #ARGV[1]>524288) or type(w.keys)~='table' or #w.keys~=11 then return reply('UNCERTAIN') end
for i=1,11 do if KEYS[i]~=w.keys[i] then return reply('UNCERTAIN') end end
local s=w.source
if type(s)~='table' or s.v~=w.v or type(s.identity)~='table' then return reply('UNCERTAIN') end
local id=s.identity
local run,fn,account,env,app=id.runId,id.functionId,id.accountId,id.envId,id.appId
local itemid=w.item_id
local tag='{estate:'..run..'}'
local expected={tag..':native:run:'..run,tag..':bulk-events:'..fn..':'..run,tag..':actions:'..fn..':'..run,tag..':metadata:'..run,tag..':stack:'..run,tag..':inputs:'..fn..':'..run,tag..':pending:'..fn..':'..run,tag..':events:'..fn..':'..run,tag..':defers-meta:'..fn..':'..run,tag..':defers-input:'..fn..':'..run,tag..':defers-control-meta:'..fn..':'..run}
for i=1,11 do if KEYS[i]~=expected[i] then return reply('UNCERTAIN') end end
-- The permanent record wins over mutable state and an unexpired SQL claim.
local record_type=redis.call('TYPE',KEYS[1]).ok
if record_type~='none' and record_type~='hash' then return reply('UNCERTAIN') end
if record_type=='hash' then
  local names={'v','sched','phase','cur','source','run','fn','account','env','app','events_sha1','item_sha1','metadata_sha1','epoch','tok','exp','lease','last_op'}
  for _,name in ipairs(names) do if redis.call('HSTRLEN',KEYS[1],name)>128 then return reply('UNCERTAIN') end end
  local receipt=redis.call('HMGET',KEYS[1],unpack(names))
  if receipt[2]~=ARGV[2] then return reply('UNCERTAIN') end
  local events_sha1=redis.sha1hex(w.events)
  local item_sha1=redis.sha1hex(w.queue_args[1])
  local metadata_sha1=redis.sha1hex(cjson.encode(w.metadata))
  local phase=receipt[3]
  if receipt[1]~='1' or receipt[5]~=w.source_sha256 or receipt[6]~=run or receipt[7]~=fn or receipt[8]~=account or receipt[9]~=env or receipt[10]~=app or receipt[11]~=events_sha1 or receipt[12]~=item_sha1 or receipt[13]~=metadata_sha1 then return reply('UNCERTAIN') end
  local epoch=tonumber(receipt[14])
  if not integer(epoch,0,MAX) or receipt[14]~=string.format('%.0f',epoch) then return reply('UNCERTAIN') end
  local function empty(v) return v==false or v=='' end
  if epoch==0 and (not empty(receipt[15]) or (not empty(receipt[16]) and receipt[16]~='0') or not empty(receipt[17]) or not empty(receipt[18])) then return reply('UNCERTAIN') end
  if phase=='skipped' then
    if epoch~=0 or receipt[4]~='' then return reply('UNCERTAIN') end
  elseif epoch==0 and (phase=='finished' or phase=='finalizing') then
    if receipt[4]~=itemid or (receipt[15] and receipt[15]~='') or (receipt[16] and receipt[16]~='0') or (receipt[17] and receipt[17]~='') or (receipt[18] and receipt[18]~='') then return reply('UNCERTAIN') end
  else
    local exp=epoch==0 and 0 or tonumber(receipt[16] or '0')
    if not integer(exp,0,TIME_MAX) or (epoch>0 and receipt[16] and receipt[16]~=string.format('%.0f',exp)) then return reply('UNCERTAIN') end
    local state={phase=phase,cur=receipt[4],epoch=epoch,tok=receipt[15] or '',exp=exp,lease=receipt[17] or ''}
    if not ol_record(KEYS[1],itemid,state,receipt[18]) then return reply('UNCERTAIN') end
  end
  return {'PROVEN',phase}
end

for i=2,11 do if redis.call('EXISTS',KEYS[i])==1 then return reply('UNCERTAIN') end end
-- Never replace this deadline with the envelope of a new claim.
local deadline=tonumber(ARGV[3])
if not integer(deadline,TIME_MIN,TIME_MAX) or ARGV[3]~=string.format('%.0f',deadline) then return reply('DEADLINE') end
local clock=redis.call('TIME')
local now=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
if now<deadline then return {'WAIT',ARGV[3]} end
return {'SAFE_ABSENT',string.format('%.0f',now)}
