-- Park a page for a retry (§11): ack+delete it from its stream, schedule it in q:delay, persist the
-- attempt counter, all at once. Only the holder whose XACKDEL removed the entry may park it, so a
-- janitor race can't leave two copies.
-- KEYS: 1 source stream  2 q:delay  3 page hash
-- ARGV: 1 msg id  2 delay member json {stream,msg}  3 due ms (Redis TIME)  4 stage  5 attempt
local r = redis.call('XACKDEL', KEYS[1], 'workers', 'IDS', 1, ARGV[1])
if r[1] == -1 then return 0 end
local t = redis.call('TIME')
redis.call('HSETNX', KEYS[3], 'first_attempt_ms_' .. ARGV[4], tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000))
redis.call('HSET', KEYS[3], 'attempts_' .. ARGV[4], ARGV[5])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[2])
return 1
