package com.screenly.booking.client;

import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.security.SecurityHeaders;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.List;
import java.util.UUID;

/**
 * Synchronous read-only client for retrieving authoritative show and screen seat pricing from event-catalog-service.
 */
@Slf4j
@Component
public class CatalogClient {

    private static final ParameterizedTypeReference<ApiResponse<CatalogShowDto>> SHOW_RESPONSE_TYPE =
            new ParameterizedTypeReference<>() {};
    private static final ParameterizedTypeReference<ApiResponse<List<CatalogSeatTemplateDto>>> SEAT_LIST_TYPE =
            new ParameterizedTypeReference<>() {};

    private final RestClient catalogRestClient;

    public CatalogClient(@Qualifier("catalogRestClient") RestClient catalogRestClient) {
        this.catalogRestClient = catalogRestClient;
    }

    public CatalogShowDto getShow(UUID showId, String correlationId) {
        try {
            ApiResponse<CatalogShowDto> response = catalogRestClient.get()
                    .uri("/api/catalog/shows/{showId}", showId)
                    .headers(headers -> applyCorrelationHeader(headers, correlationId))
                    .retrieve()
                    .body(SHOW_RESPONSE_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new DownstreamServiceException("Event catalog returned an empty show response");
            }
            return response.data();
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.NOT_FOUND) {
                throw new ResourceNotFoundException("Show not found: " + showId);
            }
            log.warn("Catalog service returned client error {} for show {}", ex.getStatusCode(), showId);
            throw new DownstreamServiceException("Unable to verify show details with Event Catalog", ex);
        } catch (RestClientException ex) {
            log.error("Catalog service communication error for show {}: {}", showId, ex.getMessage());
            throw new DownstreamServiceException("Event Catalog service is temporarily unavailable", ex);
        }
    }

    public List<CatalogSeatTemplateDto> getScreenSeats(UUID screenId, String correlationId) {
        try {
            ApiResponse<List<CatalogSeatTemplateDto>> response = catalogRestClient.get()
                    .uri("/api/catalog/screens/{screenId}/seats", screenId)
                    .headers(headers -> applyCorrelationHeader(headers, correlationId))
                    .retrieve()
                    .body(SEAT_LIST_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new DownstreamServiceException("Event catalog returned an empty seat layout response");
            }
            return response.data();
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.NOT_FOUND) {
                throw new ResourceNotFoundException("Screen seat layout not found: " + screenId);
            }
            log.warn("Catalog service returned client error {} for screen {}", ex.getStatusCode(), screenId);
            throw new DownstreamServiceException("Unable to retrieve seat pricing from Event Catalog", ex);
        } catch (RestClientException ex) {
            log.error("Catalog service communication error for screen {}: {}", screenId, ex.getMessage());
            throw new DownstreamServiceException("Event Catalog service is temporarily unavailable", ex);
        }
    }

    private void applyCorrelationHeader(org.springframework.http.HttpHeaders headers, String correlationId) {
        if (correlationId != null && !correlationId.isBlank()) {
            headers.set(SecurityHeaders.HEADER_CORRELATION_ID, correlationId);
        }
    }
}
