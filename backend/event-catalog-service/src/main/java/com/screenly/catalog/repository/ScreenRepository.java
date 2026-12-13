package com.screenly.catalog.repository;

import com.screenly.catalog.entity.Screen;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ScreenRepository extends JpaRepository<Screen, UUID> {

    @EntityGraph(attributePaths = {"venue", "venue.city"})
    Optional<Screen> findWithVenueAndCityById(UUID id);

    @EntityGraph(attributePaths = {"venue"})
    List<Screen> findAllByVenueIdOrderByNameAsc(UUID venueId);
}
