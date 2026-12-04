package com.igot.cb.rtsapi.integration;

import java.util.Map;
import reactor.core.publisher.Mono;

/** Program Coordinators and trainers of a program (cb-ext program_coordinator, active rows only). */
public interface CoordinatorClient {

    /**
     * userId -> role code of everyone active on the program: PROGRAM_COORDINATOR, or a trainer type such as
     * NATIONAL_LEAD_TRAINER / STATE_LEAD_TRAINER / STATE_MASTER_TRAINER. Empty when the program has none.
     * token: the caller's token (cb-ext reads it). Errors: RTS_TRY_AGAIN when cb-ext can't answer.
     */
    Mono<Map<String, String>> coordinators(String programId, String token);
}
