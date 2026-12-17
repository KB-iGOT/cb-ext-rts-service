package com.igot.cb.redis;

import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisPassword;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * The Redis that caches content-service reads (program and session content), from redis.host / redis.port /
 * redis.password. Its own connection, separate from the service's Redis (rts.session.redis.*); deliberately not a
 * connection-factory or template bean, so it does not replace that one. Lettuce connects on first use: the pod starts
 * even when this Redis is down, and reads then go to content-service.
 */
@Component
public class ContentCacheRedis implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(ContentCacheRedis.class);

    private final LettuceConnectionFactory factory;
    private final ReactiveStringRedisTemplate template;

    public ContentCacheRedis(@Value("${redis.host}") String host, @Value("${redis.port:6379}") int port,
            @Value("${redis.password:}") String password, @Value("${redis.timeout:2s}") Duration timeout) {
        RedisStandaloneConfiguration server = new RedisStandaloneConfiguration(host, port);
        if (password != null && !password.isBlank()) {
            server.setPassword(RedisPassword.of(password));
        }
        this.factory = new LettuceConnectionFactory(server,
                LettuceClientConfiguration.builder().commandTimeout(timeout).build());
        factory.afterPropertiesSet();
        factory.start();
        this.template = new ReactiveStringRedisTemplate(factory);
        log.info("Content cache Redis: {}:{}", host, port);
    }

    /** Commands on the content cache Redis. */
    public ReactiveStringRedisTemplate template() {
        return template;
    }

    @Override
    public void destroy() {
        factory.destroy();
    }
}
