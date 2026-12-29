package com.igot.cb.rtsapi;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.igot.cb.IdentityVerifier;
import com.igot.cb.RtsSettings;
import com.igot.cb.rtsapi.config.ResponseConsumerSettings;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import com.igot.cb.rtsapi.controller.QuestionGroupController;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;
import com.igot.cb.redis.ContentCache;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Mono;

/**
 * The rts-api beans wire up with the real application.properties, and starting them does not connect to Cassandra,
 * Elasticsearch or content-service (nothing runs on localhost here).
 */
class RtsApiContextTest {

    @Configuration
    @ComponentScan("com.igot.cb.rtsapi")
    @EnableConfigurationProperties({RtsApiSettings.class, ResponseConsumerSettings.class})
    static class Scan {
    }

    @Test
    void beansWireAndSettingsBind() {
        new ApplicationContextRunner()
                .withInitializer(new ConfigDataApplicationContextInitializer())
                // the Kafka consumer needs Spring Boot's Kafka beans; RtsResponseKafkaFlowTest starts it with a broker
                .withPropertyValues("rtsapi.response-consumer.enabled=false")
                .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class))
                .withUserConfiguration(Scan.class)
                .withBean(IdentityVerifier.class, () -> authorization -> Mono.empty())
                .withBean(RtsSettings.class, () -> new RtsSettings(null, null, null, null,
                        new RtsSettings.Auth(null, Duration.ofSeconds(60), "/rts/ws"), null))
                .withBean(ReactiveStringRedisTemplate.class, () -> mock(ReactiveStringRedisTemplate.class))
                // the content cache Redis lives outside com.igot.cb.rtsapi; mocked so nothing connects
                .withBean(ContentCache.class, () -> mock(ContentCache.class))
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(QuestionGroupController.class);
                    RtsApiSettings s = ctx.getBean(RtsApiSettings.class);
                    assertThat(s.roleClaim()).isEqualTo("user_roles");
                    assertThat(s.contentCreatorRoles()).containsExactly("CONTENT_CREATOR");
                    assertThat(s.cassandra().keyspace()).isEqualTo("sunbird_courses");
                    assertThat(s.elasticsearch().index()).isEqualTo("rts_question_group");
                    assertThat(s.contentService().readPath()).isEqualTo("/content/v4/read/{id}");
                    assertThat(s.limits().maxCharsByType()).containsEntry("TEXT", 300).containsEntry("WORD_CLOUD", 20);
                    assertThat(s.limits().maxOptions()).isEqualTo(20);
                    assertThat(s.limits().maxQuestions()).isEqualTo(10);
                    assertThat(s.limits().maxRequestBytes()).isEqualTo(65536);
                    assertThat(s.rateLimit().writesPerMinute()).isEqualTo(60);
                    assertThat(s.rateLimit().window()).isEqualTo(Duration.ofMinutes(1));
                    assertThat(s.rateLimit().keyTtl()).isEqualTo(Duration.ofMinutes(2));
                    assertThat(s.rateLimit().redisTimeout()).isEqualTo(Duration.ofSeconds(1));
                    assertThat(s.images().allowedDomains()).containsExactly("karmayogibharat.net", "igotkarmayogi.gov.in",
                            "storage.googleapis.com");
                    assertThat(s.images().maxUrlLength()).isEqualTo(2048);
                });
    }
}
