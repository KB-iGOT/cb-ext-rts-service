package com.igot.cb.redis;

import java.time.Duration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

/**
 * The one Redis of the service, from rts.session.redis.*: live rooms, passes, pub/sub and presence (websocket) and
 * launches, interaction status, rate limits and the coordinators cache (rts-api). Spring Boot's own Redis connection
 * backs off when this bean exists, and its ReactiveStringRedisTemplate is built on it, so every class shares it.
 * Needs persistence and maxmemory-policy noeviction: a lost launch key would let a second launch through.
 */
@Configuration
public class RtsSessionRedisConfig {

    @Bean
    public LettuceConnectionFactory redisConnectionFactory(@Value("${rts.session.redis.host}") String host,
            @Value("${rts.session.redis.port}") int port,
            @Value("${rts.session.redis.password:}") String password,
            @Value("${rts.session.redis.timeout:2s}") Duration timeout) {
        RedisStandaloneConfiguration server = new RedisStandaloneConfiguration(host, port);
        if (password != null && !password.isBlank()) {
            server.setPassword(RedisPassword.of(password));
        }
        return new LettuceConnectionFactory(server, LettuceClientConfiguration.builder().commandTimeout(timeout).build());
    }
}
