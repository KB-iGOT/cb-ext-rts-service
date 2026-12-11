package com.igot.cb.rtsapi.controller;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.rtsapi.common.RtsApiException;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpRequest;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * How the REST APIs read a JSON request body: Content-Type application/json (415), at most
 * rtsapi.limits.max-request-bytes (413), and parsed strictly (unknown fields, duplicate keys, trailing data, deep
 * nesting and type coercion are refused, 400). Parser details are never echoed (they can contain the input).
 */
final class JsonBodies {

    /** Field names safe to echo in an "Unknown field" message. */
    private static final Pattern FIELD_NAME = Pattern.compile("[A-Za-z0-9_]{1,50}");

    private final ObjectMapper strict;
    private final int maxRequestBytes;

    JsonBodies(RtsApiSettings settings) {
        this.maxRequestBytes = settings.limits().maxRequestBytes();
        JsonFactory factory = JsonFactory.builder()
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                .streamReadConstraints(StreamReadConstraints.builder()
                        .maxNestingDepth(settings.limits().maxJsonDepth()).build()).build();
        this.strict = JsonMapper.builder(factory)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .build();
    }

    /** The body as type, after the Content-Type and size checks. */
    <T> Mono<T> read(ServerHttpRequest request, Flux<DataBuffer> body, Class<T> type) {
        return requireJson(request).then(text(body)).map(json -> parse(json, type));
    }

    static Mono<Void> requireJson(ServerHttpRequest request) {
        MediaType type = request.getHeaders().getContentType();
        return type != null && MediaType.APPLICATION_JSON.isCompatibleWith(type) ? Mono.empty()
                : Mono.error(new RtsApiException(HttpStatus.UNSUPPORTED_MEDIA_TYPE, ErrorCodes.UNSUPPORTED_MEDIA_TYPE,
                        Constants.MSG_CONTENT_TYPE_JSON));
    }

    Mono<String> text(Flux<DataBuffer> body) {
        if (body == null) {
            return Mono.error(RtsApiException.invalid(Constants.MSG_BODY_REQUIRED));
        }
        return DataBufferUtils.join(body, maxRequestBytes)
                .map(buf -> {
                    try {
                        return buf.toString(StandardCharsets.UTF_8);
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                })
                .switchIfEmpty(Mono.error(RtsApiException.invalid(Constants.MSG_BODY_REQUIRED)))
                .onErrorMap(DataBufferLimitException.class, e -> new RtsApiException(HttpStatus.PAYLOAD_TOO_LARGE,
                        ErrorCodes.PAYLOAD_TOO_LARGE, String.format(Constants.MSG_BODY_TOO_LARGE, maxRequestBytes)));
    }

    <T> T parse(String json, Class<T> type) {
        try {
            T b = strict.readValue(json, type);
            if (b == null) {
                throw RtsApiException.invalid(String.format(Constants.VAL_REQUIRED, Constants.FIELD_REQUEST));
            }
            return b;
        } catch (RtsApiException e) {
            throw e;
        } catch (UnrecognizedPropertyException e) {
            String name = e.getPropertyName();
            throw RtsApiException.invalid(name != null && FIELD_NAME.matcher(name).matches()
                    ? String.format(Constants.MSG_UNKNOWN_FIELD_NAMED, name) : Constants.MSG_UNKNOWN_FIELD);
        } catch (Exception e) {
            // no parser detail (it can echo input back)
            throw RtsApiException.invalid(Constants.MSG_MALFORMED_JSON);
        }
    }
}
