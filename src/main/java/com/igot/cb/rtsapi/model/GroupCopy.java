package com.igot.cb.rtsapi.model;

/**
 * A #5 Copy request that passed validation. Only built by QuestionGroupValidator. The source is (programId,
 * sessionId, groupId); the copy goes to (targetProgramId, targetSessionId, targetBatchId). targetProgramId may be
 * another program (the caller's own interaction into another of their programs). title: null = "source title (Copy)".
 */
public record GroupCopy(String programId, String sessionId, String groupId, String targetProgramId,
        String targetSessionId, String targetBatchId, String title) {

    /** True when the copy goes to another program than the source's. */
    public boolean crossProgram() {
        return !programId.equals(targetProgramId);
    }
}
