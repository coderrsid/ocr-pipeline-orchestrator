-- KEYS[1] bucket hash; ARGV: op max_rate cap reserve recover_s
-- Clock is Redis TIME only. Every op refills at the CURRENT rate first.
local t = redis.call('TIME'); local now = tonumber(t[1]) + tonumber(t[2]) / 1e6
local op, max_rate, cap = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local reserve, recover_s = tonumber(ARGV[4]), tonumber(ARGV[5])
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts', 'rate', 'dec_ts', 'inc_ts')
local tokens = tonumber(b[1]) or cap
local ts = tonumber(b[2]) or now
local rate = tonumber(b[3]) or max_rate
local dec_ts = tonumber(b[4]) or 0
local inc_ts = tonumber(b[5]) or now
tokens = math.min(cap, tokens + math.max(0, now - ts) * rate)
local ret = 0
if op == 'take' then
  local need = 1 + reserve
  if tokens >= need then tokens = tokens - 1 else ret = math.ceil((need - tokens) / rate * 1000) end
elseif op == '429' then
  if now - dec_ts > 1 then
    rate = math.max(1, rate * 0.5); dec_ts = now; inc_ts = now; tokens = math.min(tokens, 0)
  end
elseif op == 'ok' then
  rate = math.min(max_rate, rate + max_rate * math.max(0, now - inc_ts) / recover_s)
  inc_ts = now
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now, 'rate', rate, 'dec_ts', dec_ts, 'inc_ts', inc_ts)
if op == 'rate' then return tostring(rate) end
return ret
