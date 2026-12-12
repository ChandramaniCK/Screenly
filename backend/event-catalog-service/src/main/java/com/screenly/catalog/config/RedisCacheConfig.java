package com.screenly.catalog.config;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ShowResponse;
import org.springframework.boot.autoconfigure.cache.RedisCacheManagerBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;

import java.time.Duration;
import java.util.List;

/**
 * Configures type-safe JSON serialization for Redis caches using Java 21 records.
 */
@Configuration
public class RedisCacheConfig {

    public static final String CACHE_CITIES = "catalog_cities";
    public static final String CACHE_EVENT_DETAILS = "catalog_event_details";
    public static final String CACHE_EVENT_SHOWS = "catalog_event_shows";

    @Bean
    public RedisCacheManagerBuilderCustomizer redisCacheManagerBuilderCustomizer(ObjectMapper objectMapper) {
        JavaType cityListType = objectMapper.getTypeFactory().constructCollectionType(List.class, CityResponse.class);
        JavaType showListType = objectMapper.getTypeFactory().constructCollectionType(List.class, ShowResponse.class);

        return builder -> builder
                .withCacheConfiguration(CACHE_CITIES, jsonConfig(objectMapper, cityListType, Duration.ofMinutes(15)))
                .withCacheConfiguration(CACHE_EVENT_DETAILS, jsonConfig(objectMapper, objectMapper.constructType(EventResponse.class), Duration.ofMinutes(5)))
                .withCacheConfiguration(CACHE_EVENT_SHOWS, jsonConfig(objectMapper, showListType, Duration.ofMinutes(2)));
    }

    private <T> RedisCacheConfiguration jsonConfig(ObjectMapper mapper, JavaType javaType, Duration ttl) {
        Jackson2JsonRedisSerializer<T> serializer = new Jackson2JsonRedisSerializer<>(mapper, javaType);
        return RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(ttl)
                .disableCachingNullValues()
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(serializer));
    }
}
