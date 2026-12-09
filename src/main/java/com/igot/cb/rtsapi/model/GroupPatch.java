package com.igot.cb.rtsapi.model;

import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * A #3a partial update that passed validation. Only built by QuestionGroupValidator.
 *
 * @param title null = unchanged
 * @param descriptionGiven false = description unchanged; true = set to description (null clears it)
 * @param updates questions changed in place, by questionId (in request order)
 * @param adds new questions, added at the end in this order
 * @param removes questionIds to remove
 */
public record GroupPatch(String programId, String sessionId, String groupId, Instant expectedUpdatedOn, String title,
        boolean descriptionGiven, String description, Map<UUID, NewQuestion> updates, List<NewQuestion> adds,
        Set<UUID> removes) {
}
