if redis.call('HGET', KEYS[1], 'status') ~= ARGV[1] then return '0' end
redis.call('HSET', KEYS[1], 'status', ARGV[2], 'pausedAt', ARGV[3])
return '1'
