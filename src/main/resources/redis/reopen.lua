if redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return '0' end
if redis.call('HGET', KEYS[1], 'status') == 'ENDED' then return '0' end
redis.call('HSET', KEYS[1], 'open', '1', 'endsAt', ARGV[2])
redis.call('HSET', KEYS[2], ARGV[4] .. ':state', 'OPEN')
redis.call('PEXPIRE', KEYS[2], ARGV[3])
return '1'
