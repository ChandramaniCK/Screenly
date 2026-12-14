package com.screenly.gateway.config;

import com.screenly.common.security.InternalIdentityAssertionService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class InternalAuthConfig {

    @Bean
    public InternalIdentityAssertionService internalIdentityAssertionService(InternalAuthProperties properties) {
        long maxAge = properties.maxAgeSeconds() > 0 ? properties.maxAgeSeconds() : 60L;
        return new InternalIdentityAssertionService(
                properties.secret(),
                maxAge,
                InternalIdentityAssertionService.DEFAULT_MAX_CLOCK_SKEW_SECONDS,
                Clock.systemUTC()
        );
    }
}
