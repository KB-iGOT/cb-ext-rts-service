local v = redis.call('HGET', KEYS[1], ARGV[1])
local open = 0
if v then open = tonumber(string.match(v, '^(%d+)')) or 0 end
if open == 0 then
  if tonumber(redis.call('HGET', KEYS[1], '~connected') or '0') >= tonumber(ARGV[2]) then return -1 end
  redis.call('HINCRBY', KEYS[1], '~connected', 1)
end
redis.call('HSET', KEYS[1], ARGV[1], (open + 1) .. '|' .. ARGV[4])
redis.call('PEXPIRE', KEYS[1], ARGV[3])
return tonumber(redis.call('HGET', KEYS[1], '~connected'))
