-- Put due delayed pages back on their streams (§11). KEYS: 1 q:delay  2 q:dead. ARGV: 1 limit.
-- XADD before ZREM, so a failed XADD can't lose the page; a member that can't be decoded or re-added
-- goes to q:dead instead of failing the whole batch. Returns the number of members handled.
-- shortcut: target streams come from the members, not KEYS; fine on single-node Redis, not Cluster-safe
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZRANGE', KEYS[1], '-inf', now, 'BYSCORE', 'LIMIT', 0, tonumber(ARGV[1]))
for _, m in ipairs(due) do
  local ok, d = pcall(cjson.decode, m)
  local added = ok and type(d) == 'table' and type(d.stream) == 'string' and type(d.msg) == 'string'
  if added then
    added = type(redis.pcall('XADD', d.stream, '*', 'm', d.msg)) == 'string'
  end
  if not added then
    redis.log(redis.LOG_WARNING, 'q:delay member dead-lettered: ' .. string.sub(m, 1, 200))
    local fromd = ok and type(d) == 'table'
    local st = fromd and type(d.stream) == 'string' and d.stream or ''
    local msg = fromd and type(d.msg) == 'string' and d.msg or m
    -- MAXLEN ~10000: see dead.lua
    redis.call('XADD', KEYS[2], 'MAXLEN', '~', 10000, '*', 'stream', st, 'msg', msg, 'reason', 'bad delay member', 'msg_id', '')
  end
  redis.call('ZREM', KEYS[1], m)
end
return #due
