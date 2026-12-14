-- Dead-letter a queue entry that can't be parsed into a page (§12.3): ack+delete it and record it in
-- q:dead, once. Pages that parse go through commit.lua instead (it applies the give-up rule too).
-- KEYS: 1 source stream  2 q:dead.  ARGV: 1 msg id  2 raw msg  3 reason.  Returns 1 if recorded.
local r = redis.call('XACKDEL', KEYS[1], 'workers', 'IDS', 1, ARGV[1])
if r[1] == -1 then return 0 end
-- q:dead MAXLEN ~10000: a dead record is <1 KB, so <=10 MB of the 128 MB noeviction budget; a poison storm can't stall commits
redis.call('XADD', KEYS[2], 'MAXLEN', '~', 10000, '*', 'stream', KEYS[1], 'msg', ARGV[2], 'reason', ARGV[3], 'msg_id', ARGV[1])
return 1
