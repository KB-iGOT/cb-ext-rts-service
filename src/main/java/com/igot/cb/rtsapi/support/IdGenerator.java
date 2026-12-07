package com.igot.cb.rtsapi.support;

import com.igot.cb.rtsapi.common.Constants;
import com.datastax.oss.driver.api.core.uuid.Uuids;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.UUID;
import org.springframework.stereotype.Component;

/**
 * Ids of RTS objects. groupId: "do_" + epoch millis + 6 random digits (same shape as other iGOT ids). questionId: a
 * time-based UUID (timeuuid), created in array order, so reading the partition returns the questions in that order.
 *
 * <p>Both generators do their one-time I/O here, at start-up: the random generator is seeded now (later calls do no
 * file reads), and the timeuuid generator works out its node id now (it looks at the host's network interfaces on first
 * use). Request threads are event-loop threads and must never block.
 */
@Component
public class IdGenerator {

    private final SecureRandom random;

    public IdGenerator() {
        SecureRandom r;
        try {
            r = SecureRandom.getInstance(Constants.SECURE_RANDOM_ALGORITHM);
        } catch (NoSuchAlgorithmException e) {
            r = new SecureRandom();
        }
        r.nextInt();
        this.random = r;
        Uuids.timeBased();
    }

    public String groupId() {
        return Constants.GROUP_ID_PREFIX + System.currentTimeMillis()
                + String.format(Constants.GROUP_ID_RANDOM_FORMAT, random.nextInt(1_000_000));
    }

    /** 6-digit join code for a launch (codes may repeat across batches; rooms are keyed by the ids). */
    public String rtsCode() {
        return String.format(Constants.RTS_CODE_FORMAT, random.nextInt(Constants.RTS_CODE_BOUND));
    }

    public UUID questionId() {
        return Uuids.timeBased();
    }
}
