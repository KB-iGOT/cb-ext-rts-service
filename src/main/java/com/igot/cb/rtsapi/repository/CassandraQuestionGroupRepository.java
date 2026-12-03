package com.igot.cb.rtsapi.repository;

import com.igot.cb.rtsapi.cassandra.CassandraOperation;
import com.igot.cb.rtsapi.cassandra.CassandraOperation.TableRecord;
import com.igot.cb.rtsapi.common.Constants;
import com.igot.cb.rtsapi.config.RtsApiSettings;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.stereotype.Component;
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
