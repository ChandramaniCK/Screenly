package com.screenly.inventory.client;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.inventory.exception.DownstreamServiceException;
import com.screenly.inventory.exception.InvalidCatalogDataException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.List;
import java.util.UUID;

/**
 * Synchronous read-only client for fetching authoritative show metadata and screen seat templates from Event Catalog.
 */
@Slf4j
@Component
public class CatalogClient {

    private static final ParameterizedTypeReference<ApiResponse<CatalogShowResponse>> SHOW_RESPONSE_TYPE =
            new ParameterizedTypeReference<>() {};
    private static final ParameterizedTypeReference<ApiResponse<List<CatalogSeatTemplateResponse>>> SEAT_LIST_TYPE =
            new ParameterizedTypeReference<>() {};

    private final RestClient catalogRestClient;

    public CatalogClient(@Qualifier("catalogRestClient") RestClient catalogRestClient) {
        this.catalogRestClient = catalogRestClient;
    }

    public CatalogShowResponse getShow(UUID showId, String correlationId) {
        try {
            ApiResponse<CatalogShowResponse> response = catalogRestClient.get()
                    .uri("/api/catalog/shows/{showId}", showId)
                    .headers(headers -> applyCorrelationHeader(headers, correlationId))
                    .retrieve()
                    .body(SHOW_RESPONSE_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new InvalidCatalogDataException("Event Catalog returned an empty show payload for show " + showId);
            }
            return response.data();
        } catch (HttpClientErrorException ex) {
            if (isRetryableClientStatus(ex.getStatusCode().value())) {
                log.warn("Transient Catalog HTTP {} while fetching show {}", ex.getStatusCode(), showId);
                throw new DownstreamServiceException("Event Catalog temporarily rejected show lookup", ex);
            }
            log.warn("Event Catalog rejected show {} with HTTP {}", showId, ex.getStatusCode());
            throw new InvalidCatalogDataException(
                    "Authoritative show missing or invalid in Event Catalog (" + ex.getStatusCode().value() + "): " + showId,
                    ex
            );
        } catch (RestClientException ex) {
            log.error("Catalog communication failure for show {}: {}", showId, ex.getMessage());
            throw new DownstreamServiceException("Event Catalog service is temporarily unavailable", ex);
        }
    }

    public List<CatalogSeatTemplateResponse> getScreenSeats(UUID screenId, String correlationId) {
        try {
            ApiResponse<List<CatalogSeatTemplateResponse>> response = catalogRestClient.get()
                    .uri("/api/catalog/screens/{screenId}/seats", screenId)
                    .headers(headers -> applyCorrelationHeader(headers, correlationId))
                    .retrieve()
                    .body(SEAT_LIST_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new InvalidCatalogDataException("Event Catalog returned an empty seat layout for screen " + screenId);
            }
            return response.data();
        } catch (HttpClientErrorException ex) {
            if (isRetryableClientStatus(ex.getStatusCode().value())) {
                log.warn("Transient Catalog HTTP {} while fetching screen {}", ex.getStatusCode(), screenId);
                throw new DownstreamServiceException("Event Catalog temporarily rejected seat layout lookup", ex);
            }
            log.warn("Event Catalog rejected screen {} with HTTP {}", screenId, ex.getStatusCode());
            throw new InvalidCatalogDataException(
                    "Authoritative screen seat layout missing or invalid in Event Catalog (" + ex.getStatusCode().value() + "): " + screenId,
                    ex
            );
        } catch (RestClientException ex) {
            log.error("Catalog communication failure for screen {}: {}", screenId, ex.getMessage());
            throw new DownstreamServiceException("Event Catalog service is temporarily unavailable", ex);
        }
    }

    private boolean isRetryableClientStatus(int statusCode) {
        return statusCode == HttpStatus.NOT_FOUND.value()
                || statusCode == HttpStatus.REQUEST_TIMEOUT.value()
                || statusCode == HttpStatus.TOO_MANY_REQUESTS.value();
    }

    private void applyCorrelationHeader(HttpHeaders headers, String correlationId) {
        if (correlationId != null && !correlationId.isBlank()) {
            headers.set(SecurityHeaders.HEADER_CORRELATION_ID, correlationId);
        }
    }
}
