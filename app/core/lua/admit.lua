-- KEYS: reserved_pages, reserved_bytes. ARGV: op, pages, bytes, max_pages, max_bytes
-- admit: reserve both budgets or neither (1/0). release: give back, never below zero.
local pages, bytes = tonumber(ARGV[2]), tonumber(ARGV[3])
local rp = tonumber(redis.call('GET', KEYS[1]) or '0')
local rb = tonumber(redis.call('GET', KEYS[2]) or '0')
if ARGV[1] == 'admit' then
  if rp + pages > tonumber(ARGV[4]) or rb + bytes > tonumber(ARGV[5]) then return 0 end
  redis.call('INCRBY', KEYS[1], pages)
  redis.call('INCRBY', KEYS[2], bytes)
  return 1
end
redis.call('SET', KEYS[1], math.max(0, rp - pages))
redis.call('SET', KEYS[2], math.max(0, rb - bytes))
return 1
