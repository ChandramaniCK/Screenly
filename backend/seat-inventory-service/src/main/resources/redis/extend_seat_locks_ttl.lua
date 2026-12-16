-- Extends TTL for seat locks only if currently owned by bookingId.
-- KEYS: screenly:seat-lock:{showId}:{seatNumber}
-- ARGV[1]: bookingId
-- ARGV[2]: ttlSeconds
local bookingId = ARGV[1]
local ttl = tonumber(ARGV[2])
if not ttl or ttl <= 0 then
    return 0
end

local updated = 0
for i = 1, #KEYS do
    if redis.call('GET', KEYS[i]) == bookingId then
        redis.call('EXPIRE', KEYS[i], ttl)
        updated = updated + 1
    end
end
return updated
