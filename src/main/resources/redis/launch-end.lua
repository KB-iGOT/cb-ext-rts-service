-- Ends a launch once (RtsSessionStoreImpl.end). KEYS[1] = the launch key (JSON string).
-- ARGV: endedBy ("" = none), endedOn (epoch ms), endReason.
-- Returns 1 when it was LIVE and is now ENDED, 0 when it was already ended, -1 when there is no launch key.
local v = redis.call('GET', KEYS[1])
if not v then
  return -1
end
local launch = cjson.decode(v)
if launch.liveStatus ~= 'LIVE' then
  return 0
end
launch.liveStatus = 'ENDED'
launch.endedBy = ARGV[1]
launch.endedOn = tonumber(ARGV[2])
launch.endReason = ARGV[3]
local ttl = redis.call('PTTL', KEYS[1])
if ttl > 0 then
  redis.call('SET', KEYS[1], cjson.encode(launch), 'PX', ttl)
else
  redis.call('SET', KEYS[1], cjson.encode(launch))
end
return 1
