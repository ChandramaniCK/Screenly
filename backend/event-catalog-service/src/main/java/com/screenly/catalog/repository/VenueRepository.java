package com.screenly.catalog.repository;

import com.screenly.catalog.entity.Venue;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface VenueRepository extends JpaRepository<Venue, UUID> {

    @EntityGraph(attributePaths = {"city"})
    List<Venue> findAllByCityNameIgnoreCaseOrderByNameAsc(String cityName);

    @EntityGraph(attributePaths = {"city"})
    List<Venue> findAllByOrderByNameAsc();

    boolean existsByCityId(UUID cityId);
}
