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
 * The RTS session Redis: where launches and the status of each live interaction are decided (SET NX and Lua
 * compare-and-set instead of Cassandra lightweight transactions). Its own connection from rts.session.redis.*, so NOC
 * can give it a separate host; until then those properties default to spring.data.redis.* (the same Redis). Not a
 * connection-factory or template bean on purpose: Spring Boot's default Redis (live rooms, passes, rate limits) stays
 * as it is. Needs persistence and maxmemory-policy noeviction: a lost key would let a second launch through.
 */
@Component
public class RtsSessionRedis implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(RtsSessionRedis.class);

    private final LettuceConnectionFactory factory;
    private final ReactiveStringRedisTemplate template;

    public RtsSessionRedis(@Value("${rts.session.redis.host}") String host,
            @Value("${rts.session.redis.port}") int port,
            @Value("${rts.session.redis.password:}") String password,
            @Value("${rts.session.redis.timeout:2s}") Duration timeout) {
        RedisStandaloneConfiguration server = new RedisStandaloneConfiguration(host, port);
        if (password != null && !password.isBlank()) {
            server.setPassword(RedisPassword.of(password));
        }
        this.factory = new LettuceConnectionFactory(server,
                LettuceClientConfiguration.builder().commandTimeout(timeout).build());
        factory.afterPropertiesSet();
        factory.start();
        this.template = new ReactiveStringRedisTemplate(factory);
        log.info("RTS session Redis: {}:{}", host, port);
    }

    /** Commands on the RTS session Redis. */
    public ReactiveStringRedisTemplate template() {
        return template;
    }

    @Override
    public void destroy() {
        factory.destroy();
    }
}
