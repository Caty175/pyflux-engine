"""Atomic transitions for one Redis Streams consumer group."""

PUBLISH = """
if redis.call('exists', KEYS[2], KEYS[3]) > 0 then return 0 end
redis.call('xadd', KEYS[1], '*', 'data', ARGV[1])
redis.call('set', KEYS[2], 'active')
return 1
"""

ACQUIRE = """
local pending = redis.call('xpending', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return 0 end
return redis.call('set', KEYS[2], ARGV[4], 'NX', 'PX', ARGV[5])
"""

RENEW = """
if redis.call('get', KEYS[2]) ~= ARGV[4] then return 0 end
redis.call('xclaim', KEYS[1], ARGV[1], ARGV[3], 0, ARGV[2], 'JUSTID')
return redis.call('pexpire', KEYS[2], ARGV[5])
"""

PROMOTE = """
local now = redis.call('time')
local due = redis.call('zrangebyscore', KEYS[1], '-inf',
    now[1]*1000 + math.floor(now[2]/1000), 'LIMIT', 0, 64)
for _, data in ipairs(due) do
    redis.call('xadd', KEYS[2], '*', 'data', data)
    redis.call('zrem', KEYS[1], data)
end
"""

FINISH = """
if redis.call('get', KEYS[2]) ~= ARGV[1] then return 0 end
if ARGV[4] == 'retry' then
    local now = redis.call('time')
    redis.call('zadd', KEYS[5], now[1]*1000 + math.floor(now[2]/1000) + ARGV[5], ARGV[6])
else
    if ARGV[4] == 'FAILED' then
        redis.call('xadd', KEYS[6], '*', 'data', ARGV[6], 'outcome', ARGV[7])
    end
    redis.call('set', KEYS[4], ARGV[7], 'EX', 86400)
    redis.call('del', KEYS[3])
end
redis.call('xack', KEYS[1], ARGV[2], ARGV[3])
redis.call('xdel', KEYS[1], ARGV[3])
redis.call('del', KEYS[2])
return 1
"""
