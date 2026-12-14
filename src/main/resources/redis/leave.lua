local v = redis.call('HGET', KEYS[1], ARGV[1])
local open, name = 0, ''
if v then
  local o, n = string.match(v, '^(%d+)|(.*)$')
  open, name = tonumber(o) or 0, n or ''
end
if open <= 0 then return (redis.call('HGET', KEYS[1], '~connected') or '0') .. ',0' end
local still = 1
open = open - 1
if open == 0 then
  redis.call('HINCRBY', KEYS[1], '~connected', -1)
  still = 0
end
redis.call('HSET', KEYS[1], ARGV[1], open .. '|' .. name)
return (redis.call('HGET', KEYS[1], '~connected') or '0') .. ',' .. still
