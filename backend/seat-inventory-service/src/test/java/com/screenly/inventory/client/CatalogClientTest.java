package com.screenly.inventory.client;

import com.screenly.common.security.SecurityHeaders;
import com.screenly.inventory.exception.DownstreamServiceException;
import com.screenly.inventory.exception.InvalidCatalogDataException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class CatalogClientTest {

    private MockRestServiceServer mockServer;
    private CatalogClient catalogClient;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://catalog.local");
        mockServer = MockRestServiceServer.bindTo(builder).build();
        catalogClient = new CatalogClient(builder.build());
    }

    @Test
    void getShowReturnsAuthoritativeShowAndPropagatesCorrelationId() {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();

        String body = """
                {
                  "success": true,
                  "message": "Show retrieved",
                  "data": {
                    "id": "%s",
                    "eventId": "%s",
                    "eventTitle": "Dune",
                    "category": "MOVIE",
                    "venueId": "%s",
                    "venueName": "PVR",
                    "venueAddress": "MG Road",
                    "city": "Bengaluru",
                    "screenId": "%s",
                    "screenName": "IMAX",
                    "showDate": "2026-12-25",
                    "startTime": "2026-12-25T14:00:00Z",
                    "endTime": "2026-12-25T16:45:00Z",
                    "priceMultiplier": 1.25,
                    "basePrice": 250.00,
                    "status": "SCHEDULED"
                  }
                }
                """.formatted(showId, eventId, UUID.randomUUID(), screenId);

        mockServer.expect(requestTo("http://catalog.local/api/catalog/shows/" + showId))
                .andExpect(method(HttpMethod.GET))
                .andExpect(header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-123"))
                .andRespond(withSuccess(body, MediaType.APPLICATION_JSON));

        CatalogShowResponse show = catalogClient.getShow(showId, "corr-123");

        assertThat(show.id()).isEqualTo(showId);
        assertThat(show.eventId()).isEqualTo(eventId);
        assertThat(show.screenId()).isEqualTo(screenId);
        assertThat(show.priceMultiplier()).isEqualByComparingTo(new BigDecimal("1.25"));
        assertThat(show.status()).isEqualTo("SCHEDULED");
        mockServer.verify();
    }

    @Test
    void getShowNotFoundThrowsRetryableDownstreamException() {
        UUID showId = UUID.randomUUID();
        mockServer.expect(requestTo("http://catalog.local/api/catalog/shows/" + showId))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));

        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-404"))
                .isInstanceOf(DownstreamServiceException.class);
        mockServer.verify();
    }

    @Test
    void getShowBadRequestThrowsInvalidCatalogDataException() {
        UUID showId = UUID.randomUUID();
        mockServer.expect(requestTo("http://catalog.local/api/catalog/shows/" + showId))
                .andRespond(withStatus(HttpStatus.BAD_REQUEST));

        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-400"))
                .isInstanceOf(InvalidCatalogDataException.class)
                .hasMessageContaining(showId.toString());
        mockServer.verify();
    }

    @Test
    void getShowRateLimitedThrowsRetryableDownstreamException() {
        UUID showId = UUID.randomUUID();
        mockServer.expect(requestTo("http://catalog.local/api/catalog/shows/" + showId))
                .andRespond(withStatus(HttpStatus.TOO_MANY_REQUESTS));

        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-429"))
                .isInstanceOf(DownstreamServiceException.class);
        mockServer.verify();
    }

    @Test
    void getShowServerErrorThrowsRetryableDownstreamException() {
        UUID showId = UUID.randomUUID();
        mockServer.expect(requestTo("http://catalog.local/api/catalog/shows/" + showId))
                .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));

        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-503"))
                .isInstanceOf(DownstreamServiceException.class);
        mockServer.verify();
    }

    @Test
    void getShowEmptyApiResponseThrowsInvalidCatalogDataException() {
        UUID showId = UUID.randomUUID();
        mockServer.expect(requestTo("http://catalog.local/api/catalog/shows/" + showId))
                .andRespond(withSuccess("{\"success\":true,\"data\":null}", MediaType.APPLICATION_JSON));

        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-null"))
                .isInstanceOf(InvalidCatalogDataException.class);
        mockServer.verify();
    }

    @Test
    void getScreenSeatsReturnsOrderedSeatTemplates() {
        UUID screenId = UUID.randomUUID();
        String body = """
                {
                  "success": true,
                  "message": "Seats retrieved",
                  "data": [
                    {
                      "id": "%s",
                      "screenId": "%s",
                      "seatNumber": "A1",
                      "rowLabel": "A",
                      "columnNumber": 1,
                      "seatTier": "REGULAR",
                      "defaultPrice": 200.00
                    },
                    {
                      "id": "%s",
                      "screenId": "%s",
                      "seatNumber": "B2",
                      "rowLabel": "B",
                      "columnNumber": 2,
                      "seatTier": "VIP",
                      "defaultPrice": 400.00
                    }
                  ]
                }
                """.formatted(UUID.randomUUID(), screenId, UUID.randomUUID(), screenId);

        mockServer.expect(requestTo("http://catalog.local/api/catalog/screens/" + screenId + "/seats"))
                .andExpect(method(HttpMethod.GET))
                .andRespond(withSuccess(body, MediaType.APPLICATION_JSON));

        List<CatalogSeatTemplateResponse> seats = catalogClient.getScreenSeats(screenId, null);

        assertThat(seats).hasSize(2);
        assertThat(seats.get(0).seatNumber()).isEqualTo("A1");
        assertThat(seats.get(1).seatTier()).isEqualTo("VIP");
        mockServer.verify();
    }

    @Test
    void getScreenSeatsNotFoundAndServerErrorsThrowRetryableDownstreamException() {
        UUID screenId = UUID.randomUUID();
        mockServer.expect(requestTo("http://catalog.local/api/catalog/screens/" + screenId + "/seats"))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));

        assertThatThrownBy(() -> catalogClient.getScreenSeats(screenId, "corr-missing"))
                .isInstanceOf(DownstreamServiceException.class);
        mockServer.verify();
        mockServer.reset();

        mockServer.expect(requestTo("http://catalog.local/api/catalog/screens/" + screenId + "/seats"))
                .andRespond(withStatus(HttpStatus.INTERNAL_SERVER_ERROR));

        assertThatThrownBy(() -> catalogClient.getScreenSeats(screenId, "corr-500"))
                .isInstanceOf(DownstreamServiceException.class);
        mockServer.verify();
    }
}
