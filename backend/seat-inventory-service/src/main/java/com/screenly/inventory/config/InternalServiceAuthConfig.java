package com.screenly.inventory.config;

import com.screenly.common.security.InternalServiceAssertionService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class InternalServiceAuthConfig {

    @Bean
    public InternalServiceAssertionService internalServiceAssertionService(
            @Value("${screenly.internal-service-auth.secret}") String secret,
            @Value("${screenly.internal-service-auth.max-age-seconds:60}") long maxAgeSeconds
    ) {
        return new InternalServiceAssertionService(
                secret,
                maxAgeSeconds,
                InternalServiceAssertionService.DEFAULT_MAX_CLOCK_SKEW_SECONDS,
                Clock.systemUTC()
        );
    }
}
