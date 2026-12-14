local f = ARGV[1] .. ':state'
if redis.call('HGET', KEYS[1], f) == 'CLOSING' then redis.call('HSET', KEYS[1], f, 'CLOSED') end
return '1'
