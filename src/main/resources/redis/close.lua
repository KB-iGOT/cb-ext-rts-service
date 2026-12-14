if ARGV[1] ~= '' and redis.call('HGET', KEYS[1], 'pushId') ~= ARGV[1] then return 'NOT_CURRENT' end
if redis.call('HGET', KEYS[2], ARGV[2] .. ':state') ~= 'OPEN' then return '0' end
redis.call('HSET', KEYS[2], ARGV[2] .. ':state', 'CLOSING')
if redis.call('HGET', KEYS[1], 'qid') == ARGV[2] then redis.call('HSET', KEYS[1], 'open', '0') end
return '1'
