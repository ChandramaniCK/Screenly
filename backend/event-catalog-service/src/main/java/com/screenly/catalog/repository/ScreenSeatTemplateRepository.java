package com.screenly.catalog.repository;

import com.screenly.catalog.entity.ScreenSeatTemplate;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface ScreenSeatTemplateRepository extends JpaRepository<ScreenSeatTemplate, UUID> {

    List<ScreenSeatTemplate> findAllByScreenIdOrderByRowLabelAscColumnNumberAsc(UUID screenId);

    void deleteAllByScreenId(UUID screenId);
}
