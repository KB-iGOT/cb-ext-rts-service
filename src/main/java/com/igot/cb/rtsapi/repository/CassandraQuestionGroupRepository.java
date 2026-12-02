package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.cassandra.CassandraOperation.TableRecord;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Question groups and their questions in Cassandra, through {@link CassandraOperation} (column → value maps, same
 * style as the other iGOT services; non-blocking). Keyspace from rtsapi.cassandra.keyspace.
 */
@Component
public class CassandraQuestionGroupRepository implements QuestionGroupRepository {

    private final CassandraOperation cassandra;
    private final String keyspace;

    public CassandraQuestionGroupRepository(CassandraOperation cassandra, RtsApiSettings settings) {
        this.cassandra = cassandra;
        this.keyspace = settings.cassandra().keyspace();
    }

    @Override
    public Mono<Void> create(GroupRow g, List<QuestionRow> questions) {
        // questions and group in one logged batch: Cassandra applies all of it or none (at most 10 + 1 rows)
        List<TableRecord> rows = new ArrayList<>();
        for (QuestionRow q : questions) {
            rows.add(new TableRecord(keyspace, Constants.TABLE_RTS_QUESTION, questionRow(g, q)));
        }
        rows.add(new TableRecord(keyspace, Constants.TABLE_RTS_QUESTION_GROUP, groupRow(g)));
        return cassandra.insertRecords(rows);
    }

    @Override
    public Mono<Optional<StoredGroup>> findGroup(String programId, String sessionId, String groupId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        key.put(Constants.GROUP_ID, groupId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_QUESTION_GROUP, key, null, 1)
                .next()
                .map(r -> Optional.of(toGroup(r)))
                .defaultIfEmpty(Optional.empty());
    }

    @Override
    public Flux<StoredQuestion> findQuestions(String programId, String groupId) {
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.GROUP_ID, groupId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_QUESTION, key, QUESTION_FIELDS, null)
                .map(CassandraQuestionGroupRepository::toQuestion);
    }

    @Override
    public Mono<Boolean> isLaunched(String programId, String sessionId, String groupId) {
        // one partition (program, session): every launched group of every batch of the session; small
        Map<String, Object> key = new LinkedHashMap<>();
        key.put(Constants.PROGRAM_ID, programId);
        key.put(Constants.SESSION_ID, sessionId);
        return cassandra.getRecordsByProperties(keyspace, Constants.TABLE_RTS_SESSION_LINK, key,
                        List.of(Constants.GROUP_ID), null)
                .any(r -> groupId.equals(r.get(Constants.GROUP_ID)));
    }

    static final List<String> QUESTION_FIELDS = List.of(Constants.QUESTION_ID, Constants.TYPE, Constants.MODE,
            Constants.BODY, Constants.MAX_CHARS, Constants.STATUS);

    static StoredGroup toGroup(Map<String, Object> r) {
        return new StoredGroup((String) r.get(Constants.PROGRAM_ID), (String) r.get(Constants.SESSION_ID),
                (String) r.get(Constants.GROUP_ID), (String) r.get(Constants.BATCH_ID), (String) r.get(Constants.TITLE),
                (String) r.get(Constants.DESCRIPTION), (String) r.get(Constants.SOURCE_GROUP_ID),
                (String) r.get(Constants.STATUS), (String) r.get(Constants.CREATED_BY),
                (Instant) r.get(Constants.CREATED_ON), (String) r.get(Constants.UPDATED_BY),
                (Instant) r.get(Constants.UPDATED_ON));
    }

    static StoredQuestion toQuestion(Map<String, Object> r) {
        return new StoredQuestion((UUID) r.get(Constants.QUESTION_ID), (String) r.get(Constants.TYPE),
                (String) r.get(Constants.MODE), (String) r.get(Constants.BODY), (Integer) r.get(Constants.MAX_CHARS),
                (String) r.get(Constants.STATUS));
    }

    static Map<String, Object> groupRow(GroupRow g) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.PROGRAM_ID, g.programId());
        m.put(Constants.SESSION_ID, g.sessionId());
        m.put(Constants.GROUP_ID, g.groupId());
        m.put(Constants.BATCH_ID, g.batchId());
        m.put(Constants.TITLE, g.title());
        m.put(Constants.DESCRIPTION, g.description());
        m.put(Constants.SOURCE_GROUP_ID, g.sourceGroupId());
        m.put(Constants.STATUS, g.status());
        m.put(Constants.CREATED_BY, g.createdBy());
        m.put(Constants.CREATED_ON, g.createdOn());
        m.put(Constants.UPDATED_BY, g.createdBy());
        m.put(Constants.UPDATED_ON, g.createdOn());
        return m;
    }

    static Map<String, Object> questionRow(GroupRow g, QuestionRow q) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(Constants.PROGRAM_ID, g.programId());
        m.put(Constants.GROUP_ID, g.groupId());
        m.put(Constants.QUESTION_ID, q.questionId());
        m.put(Constants.TYPE, q.type());
        m.put(Constants.MODE, q.mode());
        m.put(Constants.BODY, q.body());
        m.put(Constants.MAX_CHARS, q.maxChars());
        m.put(Constants.STATUS, g.status());
        m.put(Constants.CREATED_BY, g.createdBy());
        m.put(Constants.CREATED_ON, g.createdOn());
        m.put(Constants.UPDATED_BY, g.createdBy());
        m.put(Constants.UPDATED_ON, g.createdOn());
        return m;
    }
}
