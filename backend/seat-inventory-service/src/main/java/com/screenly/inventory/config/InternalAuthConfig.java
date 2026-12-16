package com.screenly.inventory.config;

import com.screenly.common.security.InternalIdentityAssertionService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class InternalAuthConfig {

    @Bean
    public InternalIdentityAssertionService internalIdentityAssertionService(
            @Value("${screenly.internal-auth.secret}") String secret,
            @Value("${screenly.internal-auth.max-age-seconds:60}") long maxAgeSeconds
    ) {
        return new InternalIdentityAssertionService(
                secret,
                maxAgeSeconds,
                InternalIdentityAssertionService.DEFAULT_MAX_CLOCK_SKEW_SECONDS,
                Clock.systemUTC()
        );
    }
}
