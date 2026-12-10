package com.igot.cb.rtsapi.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.rtsapi.TestSettings;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.ResponseConsumerSettings;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** One rts.response event → the Cassandra rows of Tech Design 4.6.1. */
class RtsResponseWriterTest {

    static final String Q1 = "8f0e1c2a-cb2e-11f0-8de9-0242ac120002";   // a timeuuid, as rts_question.question_id

    final InMemoryCassandra cassandra = new InMemoryCassandra();
    final RtsResponseWriter writer = new RtsResponseWriter(cassandra, new ObjectMapper(), TestSettings.settings(),
            new ResponseConsumerSettings(true, null, null, 0, null, 0));

    static String questionEvent(String questionId, String responses) {
        return """
                {"eid":"RTS_QUESTION_RESPONSES","eventId":"do_P1:B1:S1:grp_A:%s:1","programId":"do_P1","batchId":"B1",
                 "sessionId":"S1","rtsQuestionGroupId":"grp_A","questionId":"%s","questionType":"MULTI","mode":"GRADED",
                 "pushSeq":1,"closedReason":"NEXT","pushedOn":1795421500000,"closedOn":1795421530000,
                 "responses":%s}""".formatted(questionId, questionId, responses);
    }

    static final String TWO_ANSWERS = """
            [{"userId":"u1","name":"Asha","answer":{"choice":["o1","o2"]},"isCorrect":true,"answeredOn":1795421512000},
             {"userId":"u2","name":"Ravi","answer":{"choice":["o3"]},"isCorrect":false,"answeredOn":1795421515000}]""";

    @Test
    void questionClosedWritesOneRowPerLearner() {
        RtsResponseWriter.Outcome o = writer.write(questionEvent(Q1, TWO_ANSWERS)).block();
        assertThat(o.rows()).isEqualTo(2);
        Map<String, Object> asha = cassandra.responses.get(List.of("do_P1", "B1", "S1", "grp_A", UUID.fromString(Q1),
                "u1"));
        assertThat(asha).containsEntry(Constants.ANSWER, "{\"choice\":[\"o1\",\"o2\"]}")
                .containsEntry(Constants.IS_CORRECT, true)
                .containsEntry(Constants.ANSWERED_ON, Instant.ofEpochMilli(1795421512000L))
                .containsEntry(Constants.PUSH_SEQ, 1)
                .containsEntry(Constants.CLOSED_ON, Instant.ofEpochMilli(1795421530000L))
                .containsEntry(Constants.CLOSED_REASON, "NEXT")
                .containsEntry(Constants.USER_NAME, "Asha")   // shown in reports and the CSV
                .doesNotContainKey("name");
        assertThat(cassandra.responses).hasSize(2);
    }

    @Test
    void theSameEventTwiceLeavesTheSameRows() {
        writer.write(questionEvent(Q1, TWO_ANSWERS)).block();
        writer.write(questionEvent(Q1, TWO_ANSWERS)).block();
        assertThat(cassandra.responses).hasSize(2);
    }

    @Test
    void pollAndOpenEndedAnswersHaveNoCorrectness() {
        writer.write(questionEvent(Q1, """
                [{"userId":"u1","answer":{"text":"More examples"},"isCorrect":null,"answeredOn":1795421512000}]"""))
                .block();
        Map<String, Object> row = cassandra.responses.values().iterator().next();
        assertThat(row).containsEntry(Constants.ANSWER, "{\"text\":\"More examples\"}")
                .doesNotContainKey(Constants.IS_CORRECT)
                .doesNotContainKey(Constants.USER_NAME);   // an event without a name: the column stays empty
    }

    @Test
    void aQuestionNobodyAnsweredWritesNothing() {
        assertThat(writer.write(questionEvent(Q1, "[]")).block().rows()).isZero();
        assertThat(cassandra.writes).hasValue(0);
    }

    @Test
    void sessionEndedUpdatesTheBatchLinkRowWithRecountedResponders() {
        writer.write(questionEvent(Q1, TWO_ANSWERS)).block();
        String q2 = "9a1b2c3d-cb2e-11f0-8de9-0242ac120002";
        writer.write(questionEvent(q2, """
                [{"userId":"u1","answer":{"words":["growth"]},"answeredOn":1795421600000}]""")).block();
        String end = """
                {"eid":"RTS_SESSION_ENDED","eventId":"do_P1:B1:S1:grp_A:end","programId":"do_P1","batchId":"B1",
                 "sessionId":"S1","rtsQuestionGroupId":"grp_A","endReason":"ENDED_BY_COORDINATOR","endedOn":1795422100000,
                 "endedBy":"meena","joinedCount":46}""";
        writer.write(end).block();
        writer.write(end).block();   // redelivered: counted again, not added
        Map<String, Object> link = cassandra.links.get(List.of("do_P1", "S1", "B1", "grp_A"));
        assertThat(link).containsEntry(Constants.LIVE_STATUS, "ENDED")
                .containsEntry(Constants.ENDED_ON, Instant.ofEpochMilli(1795422100000L))
                .containsEntry(Constants.END_REASON, "ENDED_BY_COORDINATOR")
                .containsEntry(Constants.ENDED_BY, "meena")
                .containsEntry(Constants.JOINED_COUNT, 46)
                .containsEntry(Constants.RESPONDER_COUNT, 2)
                .containsEntry(Constants.UPDATED_ON, Instant.ofEpochMilli(1795422100000L));   // as the run-end record
    }

    @Test
    void eventsQueuedBeforeTheRenameStillCarryGroupId() {
        writer.write(questionEvent(Q1, TWO_ANSWERS).replace("\"rtsQuestionGroupId\"", "\"groupId\"")).block();
        assertThat(cassandra.responses).containsKey(List.of("do_P1", "B1", "S1", "grp_A", UUID.fromString(Q1), "u1"));
    }

    @Test
    void timeoutEndHasNoEndedBy() {
        writer.write("""
                {"eid":"RTS_SESSION_ENDED","programId":"do_P1","batchId":"B1","sessionId":"S1","rtsQuestionGroupId":"grp_A",
                 "endReason":"COORDINATOR_TIMEOUT","endedOn":1795422100000,"endedBy":null,"joinedCount":0}""").block();
        assertThat(cassandra.links.get(List.of("do_P1", "S1", "B1", "grp_A")))
                .containsEntry(Constants.RESPONDER_COUNT, 0).doesNotContainKey(Constants.ENDED_BY);
    }

    @Test
    void eventsThatCanNeverBeWrittenAreBad() {
        for (String bad : List.of("", "not json", "[1,2]",
                questionEvent("Q1", TWO_ANSWERS),                                   // not a UUID
                questionEvent(UUID.randomUUID().toString(), TWO_ANSWERS),           // a UUID, not a timeuuid
                questionEvent(Q1, TWO_ANSWERS).replace("\"batchId\":\"B1\",", ""),
                questionEvent(Q1, TWO_ANSWERS).replace("\"rtsQuestionGroupId\":\"grp_A\",", ""))) {
            assertThatThrownBy(() -> writer.write(bad).block()).as(bad).isInstanceOf(BadEventException.class);
        }
        assertThat(cassandra.writes).hasValue(0);
    }

    @Test
    void unknownEventsAreSkipped() {
        assertThat(writer.write("{\"eid\":\"RTS_ANSWER_REVEALED\",\"programId\":\"do_P1\"}").block().rows()).isZero();
        assertThat(cassandra.writes).hasValue(0);
    }

    @Test
    void cassandraFailuresAreLeftForTheConsumerToLog() {
        cassandra.failNext.set(1);
        assertThatThrownBy(() -> writer.write(questionEvent(Q1, TWO_ANSWERS)).block())
                .isNotInstanceOf(BadEventException.class);
    }
}
