package com.igot.cb.rtsapi.model;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/**
 * PATCH /rts/v1/program/{programId}/question-group/{rtsQuestionGroupId} body (#3a partial update). Parsed strictly
 * like {@link CreateGroupBody}: unknown fields are rejected. programId and the interaction id come from the path;
 * sessionId and updatedOn (from the last read) from the body. Leave out what doesn't change:
 * <ul>
 * <li>title: new title; left out = unchanged.</li>
 * <li>description: new description; left out = unchanged, "" = cleared.</li>
 * <li>updateQuestions: questions changed in place; each keeps its questionId and position.</li>
 * <li>addQuestions: new questions, added at the end (new questionIds are returned).</li>
 * <li>removeQuestionIds: questions to remove.</li>
 * </ul>
 */
public record PatchGroupBody(String id, String ver, JsonNode ts, JsonNode params, Request request) {

    public record Request(String sessionId, String updatedOn, String title, String description,
            List<UpdateQuestion> updateQuestions, List<CreateGroupBody.Question> addQuestions,
            List<String> removeQuestionIds) {
    }

    /** An existing question (questionId) with its complete new content, under the same rules as create. */
    public record UpdateQuestion(String questionId, String type, String mode, String text, String questionImageUrl,
            List<CreateGroupBody.Option> options, List<String> correctOptionIds, Integer maxChars) {

        public CreateGroupBody.Question content() {
            return new CreateGroupBody.Question(type, mode, text, questionImageUrl, options, correctOptionIds,
                    maxChars);
        }
    }
}
