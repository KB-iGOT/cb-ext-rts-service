-- Changes the status of one live interaction in one atomic step (QuestionGroupChangeGuardImpl), instead of a Cassandra
-- lightweight transaction. KEYS[1] = the interaction's hash {status, version}.
-- ARGV: op (VERSION | DELETE | LOCK), seen version (epoch ms the caller read; "" = not checked), new version, ttl ms.
-- A missing hash is first seeded with ACTIVE and the seen version (the caller acts only on an ACTIVE row it read).
-- VERSION: ACTIVE and still at the seen version -> new version. DELETE: ACTIVE -> DELETED.
-- LOCK: ACTIVE and still at the seen version -> LOCKED; already LOCKED (by another batch's launch) also returns 1.
-- Returns 1 when changed (or, for LOCK, locked), 0 when not.
local key = KEYS[1]
if redis.call('EXISTS', key) == 0 then
  redis.call('HMSET', key, 'status', 'ACTIVE', 'version', ARGV[2])
end
local status = redis.call('HGET', key, 'status')
local version = redis.call('HGET', key, 'version')
local op = ARGV[1]
local changed = 0
if op == 'LOCK' and status == 'LOCKED' then
  changed = 1
elseif status == 'ACTIVE' then
  if op == 'DELETE' then
    redis.call('HSET', key, 'status', 'DELETED')
    changed = 1
  elseif ARGV[2] == '' or version == ARGV[2] then
    if op == 'VERSION' then
      redis.call('HSET', key, 'version', ARGV[3])
      changed = 1
    elseif op == 'LOCK' then
      redis.call('HSET', key, 'status', 'LOCKED')
      changed = 1
    end
  end
end
redis.call('PEXPIRE', key, ARGV[4])
return changed
