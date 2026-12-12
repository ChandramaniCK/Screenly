package com.screenly.common.dto;

import java.util.List;

/**
 * Framework-agnostic paginated response contract.
 *
 * @param <T> element type
 */
public record PageResponse<T>(
        List<T> content,
        int page,
        int size,
        long totalElements,
        int totalPages,
        boolean last
) {
}
