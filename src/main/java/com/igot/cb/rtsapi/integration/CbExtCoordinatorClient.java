package com.igot.cb.rtsapi.integration;

import com.igot.cb.redis.RedisKeys;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

/**
 * cb-ext {@code GET /v1/program/{id}/coordinators} (result.coordinators[{userId, trainerType, ..}]), cached in Redis per
 * program (rts:pc:{programId}, rtsapi.coordination.cache-ttl), so most checks need no HTTP call. cb-ext answers 400 when
 * the program has no coordinators: that is an empty list, not an error. trainerType is the role name ("National Lead
 * Trainer", "Program Coordinator"); it is turned into the role code batchSettings uses (NATIONAL_LEAD_TRAINER,
 * PROGRAM_COORDINATOR). Redis problems only skip the cache. The base URL comes from configuration; the program id is
 * checked by the caller and passed as an encoded URI variable. The token is sent as a header and never logged.
 */
@Component
public class CbExtCoordinatorClient implements CoordinatorClient {

    private static final Logger log = LoggerFactory.getLogger(CbExtCoordinatorClient.class);
    private static final int MAX_RESPONSE_BYTES = 4 * 1024 * 1024;
    /** Runs of anything but letters and digits in a role name, and leading / trailing underscores. */
    private static final Pattern NON_CODE_CHARS = Pattern.compile("[^A-Z0-9]+");
    private static final Pattern EDGE_UNDERSCORES = Pattern.compile("^_+|_+$");
    private static final TypeReference<Map<String, String>> MAP = new TypeReference<>() {
    };

    private final WebClient client;
    private final RtsApiSettings.Coordination cfg;
    private final ReactiveStringRedisTemplate redis;
    private final Duration redisTimeout;
    private final ObjectMapper mapper;

    public CbExtCoordinatorClient(RtsApiSettings settings, ReactiveStringRedisTemplate redis, ObjectMapper mapper) {
        this.cfg = settings.coordination();
        this.redis = redis;
        this.redisTimeout = settings.rateLimit().redisTimeout();
        this.mapper = mapper;
        this.client = WebClient.builder().baseUrl(cfg.cbExtBaseUrl())
                .codecs(c -> c.defaultCodecs().maxInMemorySize(MAX_RESPONSE_BYTES)).build();
    }

    @Override
    public Mono<Map<String, String>> coordinators(String programId, String token) {
        String key = RedisKeys.coordinators(programId);
        return cached(key).switchIfEmpty(Mono.defer(() -> fetch(programId, token)
                .flatMap(found -> store(key, found).thenReturn(found))));
    }

    private Mono<Map<String, String>> cached(String key) {
        return redis.opsForValue().get(key)
                .timeout(redisTimeout)
                .flatMap(json -> {
                    try {
                        // an empty map is a valid entry: the program has no coordinators
                        return Mono.just(mapper.readValue(json, MAP));
                    } catch (Exception e) {
                        log.warn("Coordinator cache entry {} unreadable, reading cb-ext", key);
                        return Mono.<Map<String, String>>empty();
                    }
                })
                .onErrorResume(e -> {
                    log.warn("Coordinator cache read skipped (Redis): {}", e.toString());
                    return Mono.empty();
                });
    }

    private Mono<Void> store(String key, Map<String, String> found) {
        String json;
        try {
            json = mapper.writeValueAsString(found);
        } catch (Exception e) {
            return Mono.empty();
        }
        return redis.opsForValue().set(key, json, cfg.cacheTtl())
                .timeout(redisTimeout)
                .onErrorResume(e -> {
                    log.warn("Coordinator cache write skipped (Redis): {}", e.toString());
                    return Mono.just(false);
                })
                .then();
    }

    private Mono<Map<String, String>> fetch(String programId, String token) {
        return client.get().uri(cfg.coordinatorsPath(), programId)
                .headers(h -> {
                    if (token != null) {
                        h.set(Constants.HEADER_USER_TOKEN, token);
                    }
                })
                .accept(MediaType.APPLICATION_JSON)
                .retrieve().bodyToMono(JsonNode.class)
                .timeout(cfg.timeout())
                .map(CbExtCoordinatorClient::roles)
                .onErrorResume(e -> e instanceof WebClientResponseException w
                        && w.getStatusCode().value() == HttpStatus.BAD_REQUEST.value(), e -> {
                            // cb-ext: no active coordinators on the program
                            log.debug("No coordinators on program {}", programId);
                            return Mono.just(Map.of());
                        })
                .onErrorMap(e -> !(e instanceof RtsApiException), e -> {
                    log.warn("Program coordinators read failed for {}: {}", programId, e.toString());
                    return RtsApiException.tryAgain();
                });
    }

    /** result.coordinators[] -> userId -> role code; entries without a user id or role are skipped. */
    static Map<String, String> roles(JsonNode body) {
        Map<String, String> byUser = new HashMap<>();
        for (JsonNode c : body.path(Constants.CB_EXT_RESULT).path(Constants.CB_EXT_COORDINATORS)) {
            String userId = c.path(Constants.CB_EXT_USER_ID).asText(null);
            String code = roleCode(c.path(Constants.CB_EXT_TRAINER_TYPE).asText(null));
            if (userId != null && !userId.isBlank() && code != null) {
                byUser.put(userId, code);
            }
        }
        return Map.copyOf(byUser);
    }

    /** "National Lead Trainer" -> NATIONAL_LEAD_TRAINER; already a code stays as it is. */
    static String roleCode(String trainerType) {
        if (trainerType == null || trainerType.isBlank()) {
            return null;
        }
        String upper = trainerType.trim().toUpperCase(Locale.ROOT);
        String code = EDGE_UNDERSCORES.matcher(NON_CODE_CHARS.matcher(upper).replaceAll(Constants.UNDERSCORE))
                .replaceAll(Constants.EMPTY);
        return code.isEmpty() ? null : code;
    }
}
