-- Data loading only. Native QueueClient::authorize_http owns tuple authority;
-- service SQL owns lifecycle/source admission. This script grants neither.
-- Fixed witness-derived keys, bounded counts and length checks BEFORE returning
-- any source bytes. No SCAN, writes, receipt construction or lease checker.
if #KEYS~=12 or #ARGV~=1 or #ARGV[1]>13 then return {} end
-- owned_sdk.rs MAX_STATE: Go's 32 MiB state limit plus 1 MiB.
local budget=34603008
local function charge(n)
  budget=budget-n
  return budget>=0
end
local function typed(k,t)
  local actual=redis.call('TYPE',k).ok
  return actual==t or actual=='none'
end
if not typed(KEYS[2],'string') or not typed(KEYS[3],'hash') or not typed(KEYS[4],'hash')
  or not typed(KEYS[5],'list') or not typed(KEYS[6],'hash') or not typed(KEYS[7],'set')
  or not typed(KEYS[12],'hash') then return {} end
-- This profile has no legacy per-event list or defers.
for i=8,11 do if redis.call('EXISTS',KEYS[i])~=0 then return {} end end
-- Outstanding steps of a parallel batch (Go SavePending).
if redis.call('SCARD',KEYS[7])>1000 then return {} end
local pending=redis.call('SMEMBERS',KEYS[7])
for _,id in ipairs(pending) do if #id>1024 or not charge(#id) then return {} end end
local eventlen=redis.call('STRLEN',KEYS[2])
if eventlen==0 or eventlen>262144 or not charge(eventlen) then return {} end
local function hash(k,maxcount,maxvalue)
  if redis.call('HLEN',k)>maxcount then return nil end
  -- HKEYS remains internal to the server and has a bounded entry count. Each
  -- field/value is length-bounded before HGET or crossing the network.
  local fields=redis.call('HKEYS',k)
  local result={}
  for _,field in ipairs(fields) do
    local n=redis.call('HSTRLEN',k,field)
    if #field>1024 or n>maxvalue or not charge(#field+n) then return nil end
    result[#result+1]=field
    result[#result+1]=redis.call('HGET',k,field)
  end
  return result
end
local metadata=hash(KEYS[4],32,65536)
-- Go's absolute limit permits 10,000 sequential steps; parallel plans stay at 1,000.
local actions=hash(KEYS[3],10000,4194304)
local inputs=hash(KEYS[6],10000,4194304)
if not metadata or not actions or not inputs then return {} end
local count=redis.call('LLEN',KEYS[5])
if count>10000 then return {} end
local stack={}
for i=0,count-1 do
  local value=redis.call('LINDEX',KEYS[5],i)
  if #value>1024 or not charge(#value) then return {} end
  stack[#stack+1]=value
end
local itemlen=redis.call('HSTRLEN',KEYS[12],ARGV[1])
if itemlen==0 or itemlen>262144 or not charge(itemlen) then return {} end
return {redis.call('GET',KEYS[2]),metadata,actions,inputs,stack,redis.call('HGET',KEYS[12],ARGV[1]),pending}
