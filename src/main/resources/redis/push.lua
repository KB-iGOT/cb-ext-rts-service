if redis.call('HGET', KEYS[1], 'status') ~= 'LIVE' then return 'NOT_LIVE' end
local prev = redis.call('HGET', KEYS[1], 'pushId')
local prevOpen = redis.call('HGET', KEYS[1], 'open')
local prevQ = redis.call('HGET', KEYS[1], 'qid')
local n = redis.call('HINCRBY', KEYS[1], 'pushCount', 1)
local pid = 'P-' .. n
redis.call('HSET', KEYS[1], 'pushId', pid, 'qid', ARGV[3], 'q', ARGV[1], 'open', '1', 'endsAt', ARGV[2],
    'shown', '0', 'revealed', '0')
local f = ARGV[3] .. ':'
local seq = redis.call('HINCRBY', KEYS[2], f .. 'pushSeq', 1)
redis.call('HSET', KEYS[2], f .. 'type', ARGV[6], f .. 'mode', ARGV[7], f .. 'pushedOn', ARGV[4],
    f .. 'pushId', pid, f .. 'q', ARGV[1], f .. 'shown', '0', f .. 'revealed', '0', f .. 'state', 'OPEN')
redis.call('PEXPIRE', KEYS[2], ARGV[5])
local closed, closedQ = '', ''
if prev and prevOpen == '1' then
  closed = prev
  if prevQ and prevQ ~= ARGV[3] then closedQ = prevQ end
end
return pid .. '|' .. closed .. '|' .. closedQ .. '|' .. seq
