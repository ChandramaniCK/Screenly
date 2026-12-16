package com.screenly.inventory.service.impl;

import com.screenly.inventory.exception.DownstreamServiceException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Coordinates atomic multi-seat Redis locks via Lua scripts without permitting partial locks
 * or releasing holds owned by a different booking.
 */
@Slf4j
@Service
public class RedisSeatLockService {

    private static final String KEY_PREFIX = "screenly:seat-lock:";

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> acquireScript;
    private final DefaultRedisScript<Long> releaseScript;
    private final DefaultRedisScript<Long> extendTtlScript;

    public RedisSeatLockService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;

        this.acquireScript = new DefaultRedisScript<>();
        this.acquireScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("redis/acquire_seat_locks.lua")));
        this.acquireScript.setResultType(List.class);

        this.releaseScript = new DefaultRedisScript<>();
        this.releaseScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("redis/release_seat_locks.lua")));
        this.releaseScript.setResultType(Long.class);

        this.extendTtlScript = new DefaultRedisScript<>();
        this.extendTtlScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("redis/extend_seat_locks_ttl.lua")));
        this.extendTtlScript.setResultType(Long.class);
    }

    public LockAcquisitionResult tryAcquireLocks(
            UUID showId,
            List<String> seatNumbers,
            UUID bookingId,
            int ttlSeconds
    ) {
        List<String> keys = seatNumbers.stream()
                .map(seat -> lockKey(showId, seat))
                .toList();
        try {
            List<?> rawResult = redisTemplate.execute(
                    acquireScript,
                    keys,
                    bookingId.toString(),
                    String.valueOf(ttlSeconds)
            );
            if (rawResult == null || rawResult.isEmpty()) {
                throw new DownstreamServiceException("Redis returned an empty response while acquiring seat locks");
            }
            String status = String.valueOf(rawResult.get(0));
            if ("OK".equals(status)) {
                return LockAcquisitionResult.success();
            }
            if ("INVALID_TTL".equals(status)) {
                throw new IllegalArgumentException("Reservation TTL must be positive");
            }
            if ("CONFLICT".equals(status)) {
                String prefix = KEY_PREFIX + showId + ":";
                List<String> conflictingSeats = new ArrayList<>();
                Map<String, UUID> conflictOwners = new LinkedHashMap<>();
                for (int i = 1; i < rawResult.size(); i++) {
                    String key = String.valueOf(rawResult.get(i));
                    String seatNumber = key.startsWith(prefix) ? key.substring(prefix.length()) : key;
                    conflictingSeats.add(seatNumber);
                    String ownerRaw = redisTemplate.opsForValue().get(key);
                    if (ownerRaw != null) {
                        try {
                            conflictOwners.put(seatNumber, UUID.fromString(ownerRaw.trim()));
                        } catch (IllegalArgumentException ignored) {
                            // Ignore unparseable legacy/foreign lock values safely
                        }
                    }
                }
                return LockAcquisitionResult.conflict(conflictingSeats, conflictOwners);
            }
            throw new DownstreamServiceException("Unexpected Redis seat lock script outcome: " + status);
        } catch (DataAccessException ex) {
            log.error("Redis unavailable while acquiring locks for show {} booking {}: {}",
                    showId, bookingId, ex.getMessage());
            throw new DownstreamServiceException("Seat lock store temporarily unavailable", ex);
        }
    }

    public long releaseLocksIfOwned(UUID showId, List<String> seatNumbers, UUID bookingId) {
        if (seatNumbers == null || seatNumbers.isEmpty() || showId == null || bookingId == null) {
            return 0L;
        }
        List<String> keys = seatNumbers.stream()
                .map(seat -> lockKey(showId, seat))
                .toList();
        try {
            Long released = redisTemplate.execute(releaseScript, keys, bookingId.toString());
            return released != null ? released : 0L;
        } catch (DataAccessException ex) {
            log.warn("Best-effort Redis lock release failed for show {} booking {}: {}",
                    showId, bookingId, ex.getMessage());
            return 0L;
        }
    }

    public long extendLocksTtlIfOwned(UUID showId, List<String> seatNumbers, UUID bookingId, int ttlSeconds) {
        if (seatNumbers == null || seatNumbers.isEmpty() || showId == null || bookingId == null || ttlSeconds <= 0) {
            return 0L;
        }
        List<String> keys = seatNumbers.stream()
                .map(seat -> lockKey(showId, seat))
                .toList();
        try {
            Long updated = redisTemplate.execute(
                    extendTtlScript,
                    keys,
                    bookingId.toString(),
                    String.valueOf(ttlSeconds)
            );
            return updated != null ? updated : 0L;
        } catch (DataAccessException ex) {
            log.warn("Best-effort Redis TTL extension failed for show {} booking {}: {}",
                    showId, bookingId, ex.getMessage());
            return 0L;
        }
    }

    public String getLockOwner(UUID showId, String seatNumber) {
        try {
            return redisTemplate.opsForValue().get(lockKey(showId, seatNumber));
        } catch (DataAccessException ex) {
            log.warn("Failed inspecting Redis lock for show {} seat {}: {}", showId, seatNumber, ex.getMessage());
            return null;
        }
    }

    public static String lockKey(UUID showId, String seatNumber) {
        return KEY_PREFIX + showId + ":" + seatNumber;
    }

    public record LockAcquisitionResult(
            boolean acquired,
            List<String> conflictingSeats,
            Map<String, UUID> conflictOwners
    ) {
        public static LockAcquisitionResult success() {
            return new LockAcquisitionResult(true, List.of(), Map.of());
        }

        public static LockAcquisitionResult conflict(List<String> conflictingSeats, Map<String, UUID> conflictOwners) {
            return new LockAcquisitionResult(false, List.copyOf(conflictingSeats), Map.copyOf(conflictOwners));
        }
    }
}
