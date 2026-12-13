import os, json, time
import redis.asyncio as aredis

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
MOCK_URL = os.getenv("MOCK_URL", "http://mock:8001")

# Shared token bucket with lazy refill + AIMD rate. Clock = Redis TIME (no worker clock skew).
# KEYS[1]=bucket  ARGV: max_rate cap op(take|429|ok)
BUCKET = """
local t = redis.call('TIME'); local now = tonumber(t[1]) + tonumber(t[2]) / 1e6
local max_rate, cap, op = tonumber(ARGV[1]), tonumber(ARGV[2]), ARGV[3]
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts', 'rate', 'dec_ts')
local tokens = tonumber(b[1]) or cap
local ts = tonumber(b[2]) or now
local rate = tonumber(b[3]) or max_rate
local dec_ts = tonumber(b[4]) or 0
local need = 1 + (tonumber(ARGV[4]) or 0)
tokens = math.min(cap, tokens + (now - ts) * rate)
local ret = 0
if op == 'take' then
  if tokens >= need then tokens = tokens - 1 else ret = math.ceil((need - tokens) / rate * 1000) end
elseif op == '429' then
  if now - dec_ts > 1 then rate = math.max(1, rate * 0.5); dec_ts = now; tokens = math.min(tokens, 0) end
elseif op == 'ok' then
  rate = math.min(max_rate, rate + 0.01 * max_rate)
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now, 'rate', rate, 'dec_ts', dec_ts)
return ret
"""

# Commit a stage result atomically: state CAS, store, XACKDEL, next stage, seq, event, watermark.
# KEYS: page job seq ev queue next_queue   ARGV: stage msgid result next_payload page total
COMMIT = """
local cur = redis.call('HGET', KEYS[1], 'state')
local stage = ARGV[1]
if (stage == 'layout' and cur ~= 'PENDING') or (stage == 'vlm' and cur ~= 'LAYOUT_DONE') then
  redis.call('XACKDEL', KEYS[5], 'workers', 'IDS', 1, ARGV[2]); return -1
end
local newstate = stage == 'layout' and 'LAYOUT_DONE' or 'FINAL'
redis.call('HSET', KEYS[1], 'state', newstate, stage, ARGV[3])
redis.call('XACKDEL', KEYS[5], 'workers', 'IDS', 1, ARGV[2])
if ARGV[4] ~= '' then redis.call('XADD', KEYS[6], '*', 'm', ARGV[4]) end
local seq = redis.call('INCR', KEYS[3])
local lw = tonumber(redis.call('HGET', KEYS[2], 'lw') or '0')
local total = tonumber(ARGV[6])
if newstate == 'FINAL' then
  local jobid = redis.call('HGET', KEYS[2], 'id')
  while lw < total and redis.call('HGET', 'page:' .. jobid .. ':' .. (lw + 1), 'state') == 'FINAL' do lw = lw + 1 end
  redis.call('HSET', KEYS[2], 'lw', lw)
  redis.call('HINCRBY', KEYS[2], 'final', 1)
end
local ev = stage == 'layout' and 'page.layout' or 'page.final'
redis.call('XADD', KEYS[4], seq .. '-1', 'e', cjson.encode({event=ev, seq=seq, page=tonumber(ARGV[5]), total_pages=total, low_watermark=lw}))
if lw == total then
  seq = redis.call('INCR', KEYS[3])
  redis.call('XADD', KEYS[4], seq .. '-1', 'e', cjson.encode({event='job.completed', seq=seq, total_pages=total, low_watermark=lw}))
end
return seq
"""

def r():
    return aredis.from_url(REDIS_URL, decode_responses=True)
