if redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return '0' end
local v = ARGV[4] == '0' and '0' or '1'
redis.call('HSET', KEYS[1], ARGV[2], v)
local f = ARGV[3] .. ':'
if redis.call('HGET', KEYS[2], f .. 'pushId') == ARGV[1] then redis.call('HSET', KEYS[2], f .. ARGV[2], v) end
return '1'
