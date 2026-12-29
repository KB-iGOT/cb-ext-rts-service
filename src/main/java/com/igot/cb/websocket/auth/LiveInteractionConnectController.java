package com.igot.cb.websocket.auth;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.igot.cb.rtsapi.common.ApiResponses;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.websocket.common.RtsError;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * #14 validate (Tech Design 4.4, 7.5), in the REST module of this service: called before every WebSocket connection
 * and reconnection. Checks the caller's token, then {@link SessionAccess} (batch, session, link row, role or
 * enrolment; LAUNCH sets LIVE once), writes a one-time pass to Redis and returns it. When there is nothing to join or
 * launch (ended, or outside the session's day) it answers 200 with liveStatus and message only, and no pass. The
 * WebSocket module accepts only that pass. Path: {@code POST /rts/v1/live-interaction/connect}, ids in the body
 * (portal: /apis/proxies/v8/rts/v1/… through uiproxy; app: /api/rts/v1/… through Kong).
 * <p>Endpoint only: the work is in {@link LiveInteractionConnectService}, the response envelope in
 * {@link LiveInteractionConnectResponses}.
 */
@RestController
public class LiveInteractionConnectController {

    public record LiveInteractionConnectRequest(Body request) {
        /**
         * joinAs: optional, JOIN only. PARTICIPANT: join as a learner of the batch even when the caller is also a
         * coordinator of the program (a Program Coordinator enrolled in their own batch, from the learner portal).
         * Absent: the role follows who the caller is, as before.
         */
        public record Body(String programId, String batchId, String sessionId,
                @JsonProperty(Constants.KEY_GROUP_ID) String groupId, String action,
                String view, String rtsCode, String joinAs) {

            public Body(String programId, String batchId, String sessionId, String groupId, String action,
                    String view, String rtsCode) {
                this(programId, batchId, sessionId, groupId, action, view, rtsCode, null);
            }
        }
    }

    private final LiveInteractionConnectService connectService;

    public LiveInteractionConnectController(LiveInteractionConnectService connectService) {
        this.connectService = connectService;
    }

    @PostMapping(Constants.CONNECT_PATH)
    public Mono<ResponseEntity<Map<String, Object>>> connect(
            @RequestHeader(name = Constants.HEADER_USER_TOKEN, required = false) String userToken,
            @RequestHeader(name = Constants.HEADER_AUTHORIZATION, required = false) String authorizationHeader,
            @RequestHeader(name = Constants.HEADER_REQUEST_ID, required = false) String requestId,
            @RequestBody(required = false) LiveInteractionConnectRequest requestBody) {
        String msgId = ApiResponses.msgId(requestId);
        return connectService.connect(requestOrEmpty(requestBody), userToken, authorizationHeader)
                .map(result -> LiveInteractionConnectResponses.ok(msgId, result))
                .onErrorResume(RtsError.class, error -> Mono.just(LiveInteractionConnectResponses.error(error, msgId)));
    }

    /** A missing body or "request" becomes all-null fields, so the service answers RTS_INVALID_REQUEST. */
    private static LiveInteractionConnectRequest.Body requestOrEmpty(LiveInteractionConnectRequest requestBody) {
        return requestBody == null || requestBody.request() == null
                ? new LiveInteractionConnectRequest.Body(null, null, null, null, null, null, null)
                : requestBody.request();
    }
}
