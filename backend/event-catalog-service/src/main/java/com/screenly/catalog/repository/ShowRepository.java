package com.screenly.catalog.repository;

import com.screenly.catalog.entity.Show;
import com.screenly.catalog.entity.ShowStatus;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ShowRepository extends JpaRepository<Show, UUID> {

    @EntityGraph(attributePaths = {"event", "screen", "screen.venue", "screen.venue.city"})
    Optional<Show> findDetailedById(UUID id);

    @EntityGraph(attributePaths = {"event", "screen", "screen.venue", "screen.venue.city"})
    List<Show> findAllByEventIdAndStatusOrderByStartTimeAsc(UUID eventId, ShowStatus status);

    @EntityGraph(attributePaths = {"event", "screen", "screen.venue", "screen.venue.city"})
    List<Show> findAllByStatusOrderByStartTimeAsc(ShowStatus status);

    @Query("""
            SELECT DISTINCT s.event.id FROM Show s
            WHERE s.status = com.screenly.catalog.entity.ShowStatus.SCHEDULED
              AND LOWER(s.screen.venue.city.name) = LOWER(:city)
            """)
    List<UUID> findScheduledEventIdsByCity(@Param("city") String city);

    @Query("""
            SELECT DISTINCT s.event.id FROM Show s
            WHERE s.status = com.screenly.catalog.entity.ShowStatus.SCHEDULED
              AND s.showDate = :showDate
            """)
    List<UUID> findScheduledEventIdsByDate(@Param("showDate") LocalDate showDate);

    @Query("""
            SELECT DISTINCT s.event.id FROM Show s
            WHERE s.status = com.screenly.catalog.entity.ShowStatus.SCHEDULED
              AND LOWER(s.screen.venue.city.name) = LOWER(:city)
              AND s.showDate = :showDate
            """)
    List<UUID> findScheduledEventIdsByCityAndDate(@Param("city") String city, @Param("showDate") LocalDate showDate);

    boolean existsByScreenIdAndStatusAndStartTimeLessThanAndEndTimeGreaterThan(
            UUID screenId,
            ShowStatus status,
            Instant endTime,
            Instant startTime
    );

    boolean existsByScreenIdAndStatusAndIdNotAndStartTimeLessThanAndEndTimeGreaterThan(
            UUID screenId,
            ShowStatus status,
            UUID id,
            Instant endTime,
            Instant startTime
    );
}
