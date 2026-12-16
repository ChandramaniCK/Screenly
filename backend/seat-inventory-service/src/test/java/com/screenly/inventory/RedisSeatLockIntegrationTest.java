package com.screenly.inventory;

import com.screenly.inventory.service.impl.RedisSeatLockService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class RedisSeatLockIntegrationTest {

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private StringRedisTemplate redisTemplate;
    private RedisSeatLockService lockService;

    @BeforeEach
    void setUp() {
        LettuceConnectionFactory factory = new LettuceConnectionFactory(REDIS.getHost(), REDIS.getMappedPort(6379));
        factory.afterPropertiesSet();
        redisTemplate = new StringRedisTemplate(factory);
        redisTemplate.afterPropertiesSet();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushAll();
        lockService = new RedisSeatLockService(redisTemplate);
    }

    @Test
    void luaAcquireLocksAtomicallyPreventsPartialLocksPermitsIdempotentOwnerAndProtectsForeignRelease() {
        UUID showId = UUID.randomUUID();
        UUID ownerA = UUID.randomUUID();
        UUID ownerB = UUID.randomUUID();

        RedisSeatLockService.LockAcquisitionResult lockA =
                lockService.tryAcquireLocks(showId, List.of("A1", "A2"), ownerA, 300);
        assertThat(lockA.acquired()).isTrue();
        assertThat(lockService.getLockOwner(showId, "A1")).isEqualTo(ownerA.toString());
        assertThat(lockService.getLockOwner(showId, "A2")).isEqualTo(ownerA.toString());

        Long ttl = redisTemplate.getExpire(RedisSeatLockService.lockKey(showId, "A1"));
        assertThat(ttl).isNotNull().isBetween(1L, 300L);

        // Concurrent/overlapping attempt by ownerB requesting [A2, A3] must fail atomically with zero lock on A3
        RedisSeatLockService.LockAcquisitionResult lockB =
                lockService.tryAcquireLocks(showId, List.of("A2", "A3"), ownerB, 300);
        assertThat(lockB.acquired()).isFalse();
        assertThat(lockB.conflictingSeats()).containsExactly("A2");
        assertThat(lockB.conflictOwners()).containsEntry("A2", ownerA);
        assertThat(lockService.getLockOwner(showId, "A3")).isNull();

        // Idempotent retry by ownerA refreshes TTL cleanly
        RedisSeatLockService.LockAcquisitionResult retryA =
                lockService.tryAcquireLocks(showId, List.of("A1", "A2"), ownerA, 300);
        assertThat(retryA.acquired()).isTrue();

        // Release script must NOT release ownerA's keys when called with ownerB
        long releasedByWrongOwner = lockService.releaseLocksIfOwned(showId, List.of("A1", "A2"), ownerB);
        assertThat(releasedByWrongOwner).isZero();
        assertThat(lockService.getLockOwner(showId, "A1")).isEqualTo(ownerA.toString());

        // Non-positive TTL rejected
        assertThatThrownBy(() -> lockService.tryAcquireLocks(showId, List.of("B1"), ownerB, 0))
                .isInstanceOf(IllegalArgumentException.class);

        // Owner release succeeds
        long releasedByOwner = lockService.releaseLocksIfOwned(showId, List.of("A1", "A2"), ownerA);
        assertThat(releasedByOwner).isEqualTo(2L);
        assertThat(lockService.getLockOwner(showId, "A1")).isNull();
    }

    @Test
    void luaLockExpiresAutomaticallyWhenTtlElapses() {
        UUID showId = UUID.randomUUID();
        UUID ownerA = UUID.randomUUID();
        UUID ownerB = UUID.randomUUID();

        RedisSeatLockService.LockAcquisitionResult lockA =
                lockService.tryAcquireLocks(showId, List.of("C1"), ownerA, 1);
        assertThat(lockA.acquired()).isTrue();

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && lockService.getLockOwner(showId, "C1") != null) {
            Thread.onSpinWait();
        }
        assertThat(lockService.getLockOwner(showId, "C1")).isNull();

        RedisSeatLockService.LockAcquisitionResult lockB =
                lockService.tryAcquireLocks(showId, List.of("C1"), ownerB, 60);
        assertThat(lockB.acquired()).isTrue();
    }
}
