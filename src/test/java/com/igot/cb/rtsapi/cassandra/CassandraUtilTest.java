package com.igot.cb.rtsapi.cassandra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CassandraUtilTest {

    static Map<String, Object> map(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put((String) kv[i], kv[i + 1]);
        }
        return m;
    }

    @Test
    void insertUsesTheMapKeysInOrderAndOneMarkerPerValue() {
        assertEquals("INSERT INTO sunbird_courses.rts_question_group (program_id,session_id,group_id) VALUES (?,?,?)",
                CassandraUtil.getPreparedStatement("sunbird_courses", "rts_question_group",
                        map("program_id", "do_1", "session_id", "do_2", "group_id", "do_3")));
    }

    @Test
    void selectWithFieldsListValueAndLimit() {
        assertEquals("SELECT title,status FROM ks.t WHERE program_id = ? AND group_id IN ? LIMIT 5",
                CassandraUtil.getSelectStatement("ks", "t", map("program_id", "do_1", "group_id", List.of("a", "b")),
                        List.of("title", "status"), 5));
        assertEquals("SELECT * FROM ks.t WHERE program_id = ?",
                CassandraUtil.getSelectStatement("ks", "t", map("program_id", "do_1"), null, null));
    }

    @Test
    void updateAndDelete() {
        assertEquals("UPDATE ks.t SET status = ?, updated_on = ? WHERE program_id = ? AND group_id = ?",
                CassandraUtil.getUpdateStatement("ks", "t", map("status", "DELETED", "updated_on", 1),
                        map("program_id", "do_1", "group_id", "do_2")));
        assertEquals("DELETE FROM ks.t WHERE program_id = ? AND group_id = ?",
                CassandraUtil.getDeleteStatement("ks", "t", map("program_id", "do_1", "group_id", "do_2")));
    }

    @Test
    void conditionalUpdateAddsTheIfClauseAfterTheKey() {
        assertEquals("UPDATE ks.t SET title = ?, updated_on = ? WHERE program_id = ? AND group_id = ? "
                + "IF updated_on = ? AND status = ?",
                CassandraUtil.getConditionalUpdateStatement("ks", "t", map("title", "T", "updated_on", 2),
                        map("program_id", "do_1", "group_id", "do_2"), map("updated_on", 1, "status", "ACTIVE")));
        assertThrows(IllegalArgumentException.class, () -> CassandraUtil.getConditionalUpdateStatement("ks", "t",
                map("a", 1), map("k", 1), Map.of()));
        assertThrows(IllegalArgumentException.class, () -> CassandraUtil.getConditionalUpdateStatement("ks", "t",
                map("a", 1), map("k", 1), map("status = 'x' OR 1", 1)));
    }

    @ParameterizedTest
    @ValueSource(strings = { "title; DROP TABLE x", "a b", "a,b", "\"q\"", "", "1col", "a.b", "t)--" })
    void namesThatAreNotPlainIdentifiersAreRefused(String bad) {
        assertThrows(IllegalArgumentException.class,
                () -> CassandraUtil.getPreparedStatement("ks", "t", map(bad, "v")));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraUtil.getPreparedStatement("ks", bad, map("a", "v")));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraUtil.getSelectStatement("ks", "t", map("a", 1), List.of(bad), null));
    }

    @Test
    void keyIsRequiredForUpdateDeleteAndLimitMustBePositive() {
        assertThrows(IllegalArgumentException.class,
                () -> CassandraUtil.getUpdateStatement("ks", "t", map("a", 1), Map.of()));
        assertThrows(IllegalArgumentException.class, () -> CassandraUtil.getDeleteStatement("ks", "t", Map.of()));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraUtil.getSelectStatement("ks", "t", map("a", 1), null, 0));
        assertThrows(IllegalArgumentException.class,
                () -> CassandraUtil.getPreparedStatement("ks", "t", Map.of()));
    }

    @Test
    void insertIfNotExistsIsAConditionalInsert() {
        java.util.Map<String, Object> row = new java.util.LinkedHashMap<>();
        row.put("program_id", "p");
        row.put("rts_code", "123456");
        assertEquals("INSERT INTO ks.rts_session_link (program_id,rts_code) VALUES (?,?) IF NOT EXISTS",
                CassandraUtil.getInsertIfNotExistsStatement("ks", "rts_session_link", row));
    }
}
