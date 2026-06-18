package com.bank.cardopsproducer.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@Configuration
public class RedisConfig {
    @Bean
    public ReactiveRedisTemplate<String, String> reactiveRedisTemplate(ReactiveRedisConnectionFactory cf) {
        var ser = new StringRedisSerializer();
        var ctx = RedisSerializationContext.<String, String>newSerializationContext(ser)
                .value(ser)
                .build();
        return new ReactiveRedisTemplate<>(cf, ctx);
    }
}
