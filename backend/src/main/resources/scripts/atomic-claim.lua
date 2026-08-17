-- Atomically claim a unit for dispatch.
--
-- KEYS[1]  unit:state:<unit_id>   current state string
-- KEYS[2]  presence:<unit_id>     presence TTL key (must still exist)
-- ARGV[1]  new state to write     ("ASSIGNED")
--
-- Returns 1 on success, 0 if the unit is not AVAILABLE or presence has expired.
-- Because this runs as a single Lua script inside Redis, the check-and-set is
-- indivisible: two concurrent callers for the same unit can never both return 1.

local state    = redis.call('GET', KEYS[1])
local presence = redis.call('EXISTS', KEYS[2])

if state == false then
    return 0   -- unit not registered
end
if state ~= 'AVAILABLE' then
    return 0   -- already assigned or offline
end
if presence == 0 then
    return 0   -- presence TTL expired → unit is stale/offline
end

redis.call('SET', KEYS[1], ARGV[1])
return 1
