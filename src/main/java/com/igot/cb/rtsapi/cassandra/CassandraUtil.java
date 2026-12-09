package com.igot.cb.rtsapi.cassandra;

import static com.igot.cb.rtsapi.common.Constants.ALL_COLUMNS;
import static com.igot.cb.rtsapi.common.Constants.AND;
import static com.igot.cb.rtsapi.common.Constants.CLOSING_BRACE;
import static com.igot.cb.rtsapi.common.Constants.COMMA;
import static com.igot.cb.rtsapi.common.Constants.COMMA_SPACE;
import static com.igot.cb.rtsapi.common.Constants.DELETE_FROM;
import static com.igot.cb.rtsapi.common.Constants.DOT;
import static com.igot.cb.rtsapi.common.Constants.ERR_COLUMN_REQUIRED;
import static com.igot.cb.rtsapi.common.Constants.ERR_KEY_REQUIRED;
import static com.igot.cb.rtsapi.common.Constants.ERR_LIMIT;
import static com.igot.cb.rtsapi.common.Constants.ERR_NOT_IDENTIFIER;
import static com.igot.cb.rtsapi.common.Constants.EQUAL_WITH_QUE_MARK;
import static com.igot.cb.rtsapi.common.Constants.FROM;
import static com.igot.cb.rtsapi.common.Constants.IF;
import static com.igot.cb.rtsapi.common.Constants.IF_NOT_EXISTS;
import static com.igot.cb.rtsapi.common.Constants.INSERT_INTO;
import static com.igot.cb.rtsapi.common.Constants.IN_WITH_QUE_MARK;
import static com.igot.cb.rtsapi.common.Constants.LIMIT;
import static com.igot.cb.rtsapi.common.Constants.OPEN_BRACE;
import static com.igot.cb.rtsapi.common.Constants.QUE_MARK;
import static com.igot.cb.rtsapi.common.Constants.SELECT;
import static com.igot.cb.rtsapi.common.Constants.SET;
import static com.igot.cb.rtsapi.common.Constants.UPDATE;
import static com.igot.cb.rtsapi.common.Constants.VALUES_WITH_BRACE;
import static com.igot.cb.rtsapi.common.Constants.WHERE;

import com.datastax.oss.driver.api.core.cql.ColumnDefinition;
import com.datastax.oss.driver.api.core.cql.Row;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * CQL text for {@link CassandraOperationImpl}, built the same way as CassandraUtil.getPreparedStatement in the other
 * iGOT services: column names from the map keys, one "?" per value. Keyspace, table and column names are checked to be
 * plain CQL identifiers, so a name can never change the statement (they come from code, not from requests).
 */
public final class CassandraUtil {

    private static final Pattern IDENTIFIER = Pattern.compile("[a-zA-Z][a-zA-Z0-9_]{0,47}");

    private CassandraUtil() {
    }

    /** INSERT INTO ks.table (a,b) VALUES (?,?) for the map's keys, in the map's order. */
    public static String getPreparedStatement(String keyspace, String table, Map<String, Object> map) {
        List<String> columns = names(map.keySet());
        return INSERT_INTO + qualified(keyspace, table) + OPEN_BRACE + String.join(COMMA, columns) + VALUES_WITH_BRACE
                + String.join(COMMA, Collections.nCopies(columns.size(), QUE_MARK)) + CLOSING_BRACE;
    }

    /** SELECT fields|* FROM ks.table WHERE a = ? AND b IN ? [LIMIT n]; a List value becomes IN. */
    public static String getSelectStatement(String keyspace, String table, Map<String, Object> propertyMap,
            List<String> fields, Integer limit) {
        String select = fields == null || fields.isEmpty() ? ALL_COLUMNS : String.join(COMMA, names(fields));
        StringBuilder q = new StringBuilder(SELECT).append(select).append(FROM).append(qualified(keyspace, table));
        if (propertyMap != null && !propertyMap.isEmpty()) {
            q.append(WHERE).append(where(propertyMap));
        }
        if (limit != null) {
            if (limit < 1) {
                throw new IllegalArgumentException(ERR_LIMIT);
            }
            q.append(LIMIT).append(limit.intValue());
        }
        return q.toString();
    }

    /** UPDATE ks.table SET a = ?, b = ? WHERE k1 = ? AND k2 = ? */
    public static String getUpdateStatement(String keyspace, String table, Map<String, Object> updateAttributes,
            Map<String, Object> compositeKey) {
        List<String> sets = new ArrayList<>();
        names(updateAttributes.keySet()).forEach(c -> sets.add(c + EQUAL_WITH_QUE_MARK));
        return UPDATE + qualified(keyspace, table) + SET + String.join(COMMA_SPACE, sets) + WHERE
                + where(compositeKey);
    }

    /** INSERT … IF NOT EXISTS (a lightweight transaction): the row is written only when its primary key is free. */
    public static String getInsertIfNotExistsStatement(String keyspace, String table, Map<String, Object> map) {
        return getPreparedStatement(keyspace, table, map) + IF_NOT_EXISTS;
    }

    /**
     * UPDATE ks.table SET a = ?, b = ? WHERE k1 = ? AND k2 = ? IF c1 = ? AND c2 = ? (a lightweight transaction: the
     * row is changed only when every condition holds). Values bind in that order: sets, key, conditions.
     */
    public static String getConditionalUpdateStatement(String keyspace, String table,
            Map<String, Object> updateAttributes, Map<String, Object> compositeKey, Map<String, Object> conditions) {
        List<String> ifs = new ArrayList<>();
        names(conditions.keySet()).forEach(c -> ifs.add(c + EQUAL_WITH_QUE_MARK));
        return getUpdateStatement(keyspace, table, updateAttributes, compositeKey) + IF + String.join(AND, ifs);
    }

    /** DELETE FROM ks.table WHERE k1 = ? AND k2 = ? */
    public static String getDeleteStatement(String keyspace, String table, Map<String, Object> compositeKey) {
        return DELETE_FROM + qualified(keyspace, table) + WHERE + where(compositeKey);
    }

    /** A row as column name → value (driver types: String, Instant, UUID, Integer, Boolean ...). */
    public static Map<String, Object> toMap(Row row) {
        Map<String, Object> m = new LinkedHashMap<>();
        int i = 0;
        for (ColumnDefinition c : row.getColumnDefinitions()) {
            m.put(c.getName().asInternal(), row.getObject(i++));
        }
        return m;
    }

    private static String where(Map<String, Object> keys) {
        if (keys == null || keys.isEmpty()) {
            throw new IllegalArgumentException(ERR_KEY_REQUIRED);
        }
        List<String> parts = new ArrayList<>();
        keys.forEach((k, v) -> parts.add(name(k) + (v instanceof List ? IN_WITH_QUE_MARK : EQUAL_WITH_QUE_MARK)));
        return String.join(AND, parts);
    }

    private static String qualified(String keyspace, String table) {
        return name(keyspace) + DOT + name(table);
    }

    private static List<String> names(Iterable<String> names) {
        List<String> out = new ArrayList<>();
        names.forEach(n -> out.add(name(n)));
        if (out.isEmpty()) {
            throw new IllegalArgumentException(ERR_COLUMN_REQUIRED);
        }
        return out;
    }

    static String name(String n) {
        if (n == null || !IDENTIFIER.matcher(n).matches()) {
            throw new IllegalArgumentException(ERR_NOT_IDENTIFIER + n);
        }
        return n;
    }
}
