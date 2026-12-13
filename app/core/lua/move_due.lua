-- Put due delayed pages back on their streams (§11). KEYS: 1 q:delay. ARGV: 1 limit.
-- shortcut: target streams come from the members, not KEYS; fine on single-node Redis, not Cluster-safe
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZRANGE', KEYS[1], '-inf', now, 'BYSCORE', 'LIMIT', 0, tonumber(ARGV[1]))
for _, m in ipairs(due) do
  redis.call('ZREM', KEYS[1], m)
  local d = cjson.decode(m)
  redis.call('XADD', d.stream, '*', 'm', d.msg)
end
return #due
