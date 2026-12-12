package com.screenly.catalog.repository;

import com.screenly.catalog.entity.Event;
import com.screenly.catalog.entity.EventStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface EventRepository extends JpaRepository<Event, UUID> {

    List<Event> findAllByStatusOrderByCreatedAtDesc(EventStatus status);
}
