if redis.call('HGET', KEYS[1], 'status') == 'ENDED' then return '0' end
redis.call('HSET', KEYS[1], 'status', 'ENDED', 'open', '0')
redis.call('PEXPIRE', KEYS[1], ARGV[1])
return '1'
