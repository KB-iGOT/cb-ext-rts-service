package com.igot.cb.websocket.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.common.ErrorCodes;
import com.igot.cb.websocket.common.RtsError;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/** The connect API's envelope: success, and each RTS error code with its HTTP status. */
class LiveInteractionConnectResponsesTest {

    @Test
    void successCarriesTheResult() {
        ResponseEntity<Map<String, Object>> response = LiveInteractionConnectResponses.ok("m1", Map.of("pass", "p1"));

        Map<String, Object> body = response.getBody();
        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals(Constants.API_ID_CONNECT, body.get(Constants.KEY_ID));
        assertEquals(Constants.API_VERSION, body.get(Constants.KEY_VER));
        assertEquals(Constants.RESPONSE_CODE_OK, body.get(Constants.KEY_RESPONSE_CODE));
        assertEquals(Map.of("pass", "p1"), body.get(Constants.KEY_RESULT));
        Map<?, ?> params = (Map<?, ?>) body.get(Constants.KEY_PARAMS);
        assertEquals("m1", params.get(Constants.KEY_MSGID));
        assertEquals(Constants.PARAMS_SUCCESSFUL, params.get(Constants.KEY_STATUS));
        assertNull(params.get(Constants.KEY_ERR));
    }

    @Test
    void eachErrorCodeHasItsStatusAndIsTheResponseCode() {
        Map<String, HttpStatus> expected = Map.ofEntries(
                Map.entry(ErrorCodes.UNAUTHORIZED, HttpStatus.UNAUTHORIZED),
                Map.entry(ErrorCodes.FORBIDDEN, HttpStatus.FORBIDDEN),
                Map.entry(ErrorCodes.NOT_ENROLLED, HttpStatus.FORBIDDEN),
                Map.entry(ErrorCodes.NOT_FOUND, HttpStatus.NOT_FOUND),
                Map.entry(ErrorCodes.SESSION_NOT_LIVE, HttpStatus.CONFLICT),
                Map.entry(ErrorCodes.BATCH_CLOSED, HttpStatus.CONFLICT),
                Map.entry(ErrorCodes.BATCH_NOT_STARTED, HttpStatus.CONFLICT),
                Map.entry(ErrorCodes.GROUP_DELETED, HttpStatus.CONFLICT),
                Map.entry(ErrorCodes.CONFLICT, HttpStatus.CONFLICT),
                Map.entry(ErrorCodes.TRY_AGAIN, HttpStatus.SERVICE_UNAVAILABLE),
                Map.entry(ErrorCodes.TOO_MANY_REQUESTS, HttpStatus.TOO_MANY_REQUESTS),
                Map.entry(ErrorCodes.INVALID_REQUEST, HttpStatus.BAD_REQUEST),
                Map.entry(ErrorCodes.INVALID_CODE, HttpStatus.BAD_REQUEST));

        expected.forEach((code, status) -> {
            ResponseEntity<Map<String, Object>> response =
                    LiveInteractionConnectResponses.error(new RtsError(code, "msg " + code), "m1");
            Map<String, Object> body = response.getBody();
            Map<?, ?> params = (Map<?, ?>) body.get(Constants.KEY_PARAMS);
            assertEquals(status, response.getStatusCode(), code);
            assertEquals(code, body.get(Constants.KEY_RESPONSE_CODE));
            assertEquals(Map.of(), body.get(Constants.KEY_RESULT));
            assertEquals(Constants.PARAMS_FAILED, params.get(Constants.KEY_STATUS));
            assertEquals(code, params.get(Constants.KEY_ERR));
            assertEquals("msg " + code, params.get(Constants.KEY_ERRMSG));
        });
    }

    @Test
    void anUnauthenticatedTokenIsAnsweredAsUnauthorized() {
        ResponseEntity<Map<String, Object>> response = LiveInteractionConnectResponses.error(
                new RtsError(Constants.ERR_UNAUTHENTICATED, "bad token"), "m1");

        assertEquals(HttpStatus.UNAUTHORIZED, response.getStatusCode());
        assertEquals(ErrorCodes.UNAUTHORIZED, response.getBody().get(Constants.KEY_RESPONSE_CODE));
    }
}
