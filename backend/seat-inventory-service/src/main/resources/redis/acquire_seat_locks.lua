-- Atomically validates all requested seat keys before locking any of them.
-- KEYS: screenly:seat-lock:{showId}:{seatNumber}
-- ARGV[1]: bookingId
-- ARGV[2]: ttlSeconds
local bookingId = ARGV[1]
local ttl = tonumber(ARGV[2])
if not ttl or ttl <= 0 then
    return { 'INVALID_TTL' }
end

local conflicts = {}
for i = 1, #KEYS do
    local existing = redis.call('GET', KEYS[i])
    if existing and existing ~= bookingId then
        table.insert(conflicts, KEYS[i])
    end
end

if #conflicts > 0 then
    table.insert(conflicts, 1, 'CONFLICT')
    return conflicts
end

for i = 1, #KEYS do
    redis.call('SET', KEYS[i], bookingId, 'EX', ttl)
end

return { 'OK' }
