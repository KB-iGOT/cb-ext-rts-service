if redis.call('HEXISTS', KEYS[1], 'programId') == 0 then
  redis.call('HSET', KEYS[1], 'programId', ARGV[1], 'batchId', ARGV[2], 'sessionId', ARGV[3],
    'groupId', ARGV[4])
end
if redis.call('PTTL', KEYS[1]) < 0 then redis.call('PEXPIRE', KEYS[1], ARGV[5]) end
return '1'
