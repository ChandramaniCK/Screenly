-- Releases seat locks only if currently held by the supplied bookingId.
-- KEYS: screenly:seat-lock:{showId}:{seatNumber}
-- ARGV[1]: bookingId
local bookingId = ARGV[1]
local released = 0
for i = 1, #KEYS do
    local existing = redis.call('GET', KEYS[i])
    if existing == bookingId then
        redis.call('DEL', KEYS[i])
        released = released + 1
    end
end
return released
