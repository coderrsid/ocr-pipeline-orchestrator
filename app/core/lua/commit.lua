-- Atomic page commit (§12.2): state CAS, result, ack, next-stage enqueue, client event, watermark,
-- completion. Result, ack, next work and the event can never disagree.
-- KEYS: 1 page  2 job  3 seq  4 ev  5 source stream  6 q:vlm  7 reserved pages  8 reserved bytes  9 q:dead
-- ARGV: 1 stage(layout|vlm)  2 msg id  3 result json  4 next msg json  5 page  6 total
--       7 mode(ok|fallback|failed)  8 ttl s  9 job id  10 trace id  11 dead-letter reason ('' = none)
--       12 this msg json (when dead-lettering)
-- Returns the page event's seq (job.completed, if emitted, is seq+1), or -1 for a stale/duplicate commit.
local stage, mode, page, total = ARGV[1], ARGV[7], tonumber(ARGV[5]), tonumber(ARGV[6])
local cur = redis.call('HGET', KEYS[1], 'state')
local acked = redis.call('XACKDEL', KEYS[5], 'workers', 'IDS', 1, ARGV[2])
if cur ~= (stage == 'layout' and 'PENDING' or 'LAYOUT_DONE') then return -1 end
-- recorded only by the commit that both acked the entry and moved the page: no duplicate or stale record
if ARGV[11] ~= '' and acked[1] ~= -1 then
  -- MAXLEN ~10000: see dead.lua
  redis.call('XADD', KEYS[9], 'MAXLEN', '~', 10000, '*', 'stream', KEYS[5], 'msg', ARGV[12], 'reason', ARGV[11], 'msg_id', ARGV[2])
end

local new, field, ev, result, stored = 'FINAL', 'vlm', 'page.final', ARGV[3], ARGV[3]
if mode == 'failed' then
  new, field, ev = 'FAILED', 'error', 'page.failed'
  redis.call('HINCRBY', KEYS[2], 'pages_failed', 1)
elseif stage == 'layout' then
  new, field, ev = 'LAYOUT_DONE', 'layout', 'page.layout'
  redis.call('XADD', KEYS[6], '*', 'm', ARGV[4])
elseif mode == 'fallback' then
  -- the layout result already in hand is the page's output (§11)
  result = redis.call('HGET', KEYS[1], 'layout') or '{}'
  stored = '{"fallback":true}'
  redis.call('HINCRBY', KEYS[2], 'pages_low_conf', 1)
end
redis.call('HSET', KEYS[1], 'state', new, field, stored)
local final = tonumber(redis.call('HGET', KEYS[2], 'pages_final') or '0')
if new == 'FINAL' then final = redis.call('HINCRBY', KEYS[2], 'pages_final', 1) end

local seen = math.max(tonumber(redis.call('HGET', KEYS[2], 'max_page_seen') or '0'), page)
local lw = tonumber(redis.call('HGET', KEYS[2], 'low_watermark') or '0')
if new ~= 'LAYOUT_DONE' then
  -- shortcut: page keys built here, not passed in KEYS; fine on single-node Redis, not Cluster-safe
  while lw < total do
    local s = redis.call('HGET', 'page:' .. ARGV[9] .. ':' .. (lw + 1), 'state')
    if s ~= 'FINAL' and s ~= 'FAILED' then break end
    lw = lw + 1
  end
end
redis.call('HSET', KEYS[2], 'max_page_seen', seen, 'low_watermark', lw, 'status', 'PROCESSING')

local seq = redis.call('INCR', KEYS[3])
local head = cjson.encode({event = ev, job_id = ARGV[9], seq = seq, page = page, total_pages = total,
  low_watermark = lw, window = {lw + 1, seen}, pages_final = final,
  confidence = (mode == 'ok') and 'high' or 'low', fallback = mode == 'fallback', trace_id = ARGV[10]})
-- splice the stored JSON in verbatim: a cjson round trip would turn [] into {} and reformat floats
redis.call('XADD', KEYS[4], seq .. '-1', 'e', string.sub(head, 1, -2) .. ',"result":' .. result .. '}')

if lw == total then
  local j = redis.call('HMGET', KEYS[2], 'pages_failed', 'pages_low_conf', 'reserved_bytes')
  local failed, low = tonumber(j[1] or '0'), tonumber(j[2] or '0')
  redis.call('HSET', KEYS[2], 'status', (failed + low > 0) and 'COMPLETED_DEGRADED' or 'COMPLETED')
  redis.call('XADD', KEYS[4], (seq + 1) .. '-1', 'e', cjson.encode({event = 'job.completed',
    job_id = ARGV[9], seq = seq + 1, total_pages = total, low_watermark = lw, window = {lw + 1, seen},
    pages_final = final, pages_failed = failed, pages_low_conf = low, trace_id = ARGV[10]}))
  redis.call('SET', KEYS[3], seq + 1)
  -- release admission (§10.4), clamped so a double release can never go negative
  local rel = {{KEYS[7], total}, {KEYS[8], tonumber(j[3] or '0')}}
  for _, kv in ipairs(rel) do
    if redis.call('DECRBY', kv[1], kv[2]) < 0 then redis.call('SET', kv[1], 0) end
  end
  local ttl = tonumber(ARGV[8])
  for _, k in ipairs({KEYS[2], KEYS[3], KEYS[4]}) do redis.call('EXPIRE', k, ttl) end
  for n = 1, total do redis.call('EXPIRE', 'page:' .. ARGV[9] .. ':' .. n, ttl) end
end
return seq
