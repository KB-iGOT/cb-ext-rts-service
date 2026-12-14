if redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return '0' end
redis.call('HSET', KEYS[1], ARGV[2], '1')
local f = ARGV[3] .. ':'
if redis.call('HGET', KEYS[2], f .. 'pushId') == ARGV[1] then redis.call('HSET', KEYS[2], f .. ARGV[2], '1') end
return '1'
