package com.igot.cb.rtsapi.model;

import com.igot.cb.rtsapi.model.NewGroup.NewQuestion;
import java.time.Instant;
import java.util.List;

/**
 * A #3 Update request that passed validation (trimmed text, defaults applied). Only built by QuestionGroupValidator.
 * expectedUpdatedOn: the updatedOn the caller last read; the update is refused (409) if the interaction has changed
 * since.
 */
public record GroupUpdate(String programId, String sessionId, String groupId, Instant expectedUpdatedOn, String title,
        String description, List<NewQuestion> questions) {
}
