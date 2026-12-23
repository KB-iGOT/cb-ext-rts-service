local cur = redis.call('HGET', KEYS[1], 'pushId')
if not cur then return 'NO_ACTIVE_QUESTION' end
if cur ~= ARGV[1] then return 'NOT_CURRENT_QUESTION' end
if redis.call('HGET', KEYS[1], 'open') ~= '1' then return 'ANSWERS_STOPPED' end
if redis.call('HGET', KEYS[1], 'status') ~= 'LIVE' then return 'ANSWERS_STOPPED' end
local e = redis.call('HGET', KEYS[1], 'endsAt')
if e and e ~= '' and tonumber(ARGV[3]) > tonumber(e) + tonumber(ARGV[4]) then return 'ANSWERS_STOPPED' end
if redis.call('HSETNX', KEYS[2], ARGV[2], ARGV[5]) == 0 then return 'ALREADY_ANSWERED' end
redis.call('HINCRBY', KEYS[3], 'total', 1)
for c in string.gmatch(ARGV[6], '[^\31]+') do redis.call('HINCRBY', KEYS[3], 'c:' .. c, 1) end
if ARGV[7] ~= '' then
  -- key, as written, key, as written, ...: count by key, show the word as first written (w:{key} in the counts hash)
  local parts = {}
  for p in string.gmatch(ARGV[7], '[^\31]+') do parts[#parts + 1] = p end
  for i = 1, #parts - 1, 2 do
    redis.call('ZINCRBY', KEYS[4], 1, parts[i])
    redis.call('HSETNX', KEYS[3], 'w:' .. parts[i], parts[i + 1])
  end
  redis.call('PEXPIRE', KEYS[4], ARGV[9])
end
if ARGV[8] ~= '' then
  redis.call('RPUSH', KEYS[5], ARGV[8])
  redis.call('PEXPIRE', KEYS[5], ARGV[9])
end
redis.call('PEXPIRE', KEYS[2], ARGV[9])
redis.call('PEXPIRE', KEYS[3], ARGV[9])
return 'RECORDED'
