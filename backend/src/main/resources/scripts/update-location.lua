-- Atomically update a unit's location, rejecting stale updates.
--
-- KEYS[1]  units:geo              GEO sorted set
-- KEYS[2]  presence:<unit_id>     presence TTL key
-- KEYS[3]  unit:last_ts:<unit_id> last-seen epoch-millis
--
-- ARGV[1]  lon
-- ARGV[2]  lat
-- ARGV[3]  unit_id
-- ARGV[4]  timestamp (epoch millis)
-- ARGV[5]  presence TTL seconds
--
-- Returns 1 if applied, 0 if the update was stale (older than last known).

local last_ts = redis.call('GET', KEYS[3])

if last_ts ~= false and tonumber(ARGV[4]) <= tonumber(last_ts) then
    return 0   -- stale update: discard
end

redis.call('GEOADD',  KEYS[1], ARGV[1], ARGV[2], ARGV[3])
redis.call('SET',     KEYS[2], 'ONLINE', 'EX', tonumber(ARGV[5]))
redis.call('SET',     KEYS[3], ARGV[4])
return 1
