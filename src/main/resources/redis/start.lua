local s = redis.call('HGET', KEYS[1], 'status')
if s == 'LIVE' or s == 'PAUSED' then return '0' end
if s == 'ENDED' then return 'ENDED' end
redis.call('HDEL', KEYS[1], 'pushId', 'qid', 'q', 'open', 'endsAt', 'shown', 'revealed')
redis.call('HSET', KEYS[1], 'roomId', ARGV[1], 'status', 'LIVE', 'coordinatorId', ARGV[2],
    'pausedAt', '0', 'pushCount', '0')
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return '1'
