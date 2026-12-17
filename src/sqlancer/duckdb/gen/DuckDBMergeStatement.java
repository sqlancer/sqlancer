package sqlancer.duckdb.gen;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import sqlancer.duckdb.DuckDBSchema.DuckDBTable;

/**
 * A generated {@code MERGE INTO} statement, kept in a structured form so that it can be rendered both as the statement
 * itself and as an equivalent sequence of DELETE, UPDATE and INSERT statements.
 *
 * <p>
 * The target is referred to by its table name and the source by the alias {@value #SOURCE_ALIAS}; all conditions and
 * value expressions are stored as SQL text that already uses these two qualifiers, so the very same text is used by the
 * MERGE and by the decomposed statements.
 */
public final class DuckDBMergeStatement {

    /** The alias of the source relation, in the MERGE and in the decomposed statements. */
    public static final String SOURCE_ALIAS = "s";

    private static final String SOURCE_ROWS = "merge_source";
    private static final String SOURCE_ROW_ID = "merge_srid";
    private static final String MATCHED_PAIRS = "merge_pairs";
    private static final String UNMATCHED_SOURCE = "merge_unmatched_source";
    private static final String UNMATCHED_TARGET = "merge_unmatched_target";

    private final DuckDBTable target;
    private final String sourceName;
    private final String onCondition;
    private final List<WhenClause> clauses;

    public enum ClauseKind {
        MATCHED("WHEN MATCHED"), NOT_MATCHED_BY_TARGET("WHEN NOT MATCHED BY TARGET"),
        NOT_MATCHED_BY_SOURCE("WHEN NOT MATCHED BY SOURCE");

        private final String text;

        ClauseKind(String text) {
            this.text = text;
        }
    }

    public enum ClauseAction {
        UPDATE, DELETE, INSERT, INSERT_BY_NAME, DO_NOTHING
    }

    /** One {@code WHEN ... THEN ...} clause. */
    public static final class WhenClause {

        private final ClauseKind kind;
        private final String condition; // null for an unconditional clause
        private final ClauseAction action;
        private final List<String> columns; // target columns written by UPDATE or INSERT
        private final List<String> values; // one value expression per column

        public WhenClause(ClauseKind kind, String condition, ClauseAction action, List<String> columns,
                List<String> values) {
            this.kind = kind;
            this.condition = condition;
            this.action = action;
            this.columns = new ArrayList<>(columns);
            this.values = new ArrayList<>(values);
        }

        public ClauseKind getKind() {
            return kind;
        }

        private String assignments() {
            List<String> assignments = new ArrayList<>();
            for (int i = 0; i < columns.size(); i++) {
                assignments.add(columns.get(i) + " = " + values.get(i));
            }
            return String.join(", ", assignments);
        }

        private String asString() {
            StringBuilder sb = new StringBuilder(kind.text);
            if (condition != null) {
                sb.append(" AND ").append(condition);
            }
            sb.append(" THEN ");
            switch (action) {
            case UPDATE:
                sb.append("UPDATE SET ").append(assignments());
                break;
            case DELETE:
                sb.append("DELETE");
                break;
            case INSERT:
                sb.append("INSERT (").append(String.join(", ", columns)).append(") VALUES (")
                        .append(String.join(", ", values)).append(")");
                break;
            case INSERT_BY_NAME:
                sb.append("INSERT BY NAME");
                break;
            case DO_NOTHING:
                sb.append("DO NOTHING");
                break;
            default:
                throw new AssertionError(action);
            }
            return sb.toString();
        }

    }

    public DuckDBMergeStatement(DuckDBTable target, String sourceName, String onCondition, List<WhenClause> clauses) {
        this.target = target;
        this.sourceName = sourceName;
        this.onCondition = onCondition;
        this.clauses = new ArrayList<>(clauses);
    }

    public DuckDBTable getTarget() {
        return target;
    }

    public String asString() {
        StringBuilder sb = new StringBuilder("MERGE INTO ");
        sb.append(target.getName()).append(" USING ").append(sourceName).append(" AS ").append(SOURCE_ALIAS);
        sb.append(" ON ").append(onCondition);
        for (WhenClause clause : clauses) {
            sb.append(' ').append(clause.asString());
        }
        return sb.toString();
    }

    // The first clause of the given kind whose condition holds decides what happens to a row, so the clause is chosen
    // with a CASE that lists the conditions in the order of the statement. The result is the 1-based position of the
    // clause in the statement, or 0 if no clause applies.
    private String chosenClause(ClauseKind kind) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < clauses.size(); i++) {
            WhenClause clause = clauses.get(i);
            if (clause.kind == kind) {
                sb.append(" WHEN ").append(clause.condition == null ? "TRUE" : clause.condition).append(" THEN ")
                        .append(i + 1);
            }
        }
        return sb.length() == 0 ? "0" : "CASE" + sb + " ELSE 0 END";
    }

    /**
     * Statements that compute, on the current state of the database, which clause applies to every pair of matching
     * rows, to every source row without a match and to every target row without a match. They must run before any of
     * the statements returned by {@link #getApplyStatements()}, which then no longer depend on each other's effects.
     *
     * @return the statements, to be executed in order
     */
    public List<String> getPlanStatements() {
        String t = target.getName();
        List<String> statements = new ArrayList<>();
        statements.add(String.format("CREATE TEMP TABLE %s AS SELECT row_number() OVER () AS %s, * FROM %s",
                SOURCE_ROWS, SOURCE_ROW_ID, sourceName));
        statements.add(String.format(
                "CREATE TEMP TABLE %s AS SELECT %s.rowid AS trid, %s.%s AS srid, %s AS clause FROM %s JOIN %s AS %s ON %s",
                MATCHED_PAIRS, t, SOURCE_ALIAS, SOURCE_ROW_ID, chosenClause(ClauseKind.MATCHED), t, SOURCE_ROWS,
                SOURCE_ALIAS, onCondition));
        statements.add(String.format(
                "CREATE TEMP TABLE %s AS SELECT %s.%s AS srid, %s AS clause FROM %s AS %s"
                        + " WHERE %s.%s NOT IN (SELECT srid FROM %s)",
                UNMATCHED_SOURCE, SOURCE_ALIAS, SOURCE_ROW_ID, chosenClause(ClauseKind.NOT_MATCHED_BY_TARGET),
                SOURCE_ROWS, SOURCE_ALIAS, SOURCE_ALIAS, SOURCE_ROW_ID, MATCHED_PAIRS));
        statements.add(String.format(
                "CREATE TEMP TABLE %s AS SELECT %s.rowid AS trid, %s AS clause FROM %s"
                        + " WHERE %s.rowid NOT IN (SELECT trid FROM %s)",
                UNMATCHED_TARGET, t, chosenClause(ClauseKind.NOT_MATCHED_BY_SOURCE), t, t, MATCHED_PAIRS));
        return statements;
    }

    /**
     * A query that counts the target rows that match more than one source row and would be updated or deleted for more
     * than one of them. The outcome of such a MERGE is not well defined (the DuckDB documentation states that the
     * statement fails, see https://github.com/duckdb/duckdb/issues/29861), so it must not be compared.
     *
     * @return the query, which yields a single number
     */
    public String getAmbiguousRowsQuery() {
        List<String> writing = new ArrayList<>();
        for (int i = 0; i < clauses.size(); i++) {
            WhenClause clause = clauses.get(i);
            if (clause.kind == ClauseKind.MATCHED
                    && (clause.action == ClauseAction.UPDATE || clause.action == ClauseAction.DELETE)) {
                writing.add(String.valueOf(i + 1));
            }
        }
        if (writing.isEmpty()) {
            return "SELECT 0";
        }
        return String.format(
                "SELECT count(*) FROM (SELECT trid FROM %s WHERE clause IN (%s) GROUP BY trid HAVING count(*) > 1)",
                MATCHED_PAIRS, String.join(", ", writing));
    }

    /**
     * The DELETE, UPDATE and INSERT statements that have the effect of the MERGE, given the tables created by
     * {@link #getPlanStatements()}. Every target row is written by at most one of them (provided that
     * {@link #getAmbiguousRowsQuery()} yields 0) and the rows are located by their rowid, so the statements do not see
     * each other's changes.
     *
     * @return the statements, to be executed in order
     */
    public List<String> getApplyStatements() {
        String t = target.getName();
        List<String> deletes = new ArrayList<>();
        List<String> updates = new ArrayList<>();
        List<String> inserts = new ArrayList<>();
        for (int i = 0; i < clauses.size(); i++) {
            WhenClause clause = clauses.get(i);
            int position = i + 1;
            String plan = clause.kind == ClauseKind.MATCHED ? MATCHED_PAIRS : UNMATCHED_TARGET;
            String unmatchedSourceRows = String.format(
                    "FROM %s AS %s WHERE %s.%s IN (SELECT srid FROM %s WHERE clause = %d)", SOURCE_ROWS, SOURCE_ALIAS,
                    SOURCE_ALIAS, SOURCE_ROW_ID, UNMATCHED_SOURCE, position);
            switch (clause.action) {
            case DELETE:
                deletes.add(String.format("DELETE FROM %s WHERE %s.rowid IN (SELECT trid FROM %s WHERE clause = %d)", t,
                        t, plan, position));
                break;
            case UPDATE:
                if (clause.kind == ClauseKind.MATCHED) {
                    updates.add(String.format(
                            "UPDATE %s SET %s FROM (SELECT p.trid AS merge_trid, x.* FROM %s AS p JOIN %s AS x"
                                    + " ON p.srid = x.%s WHERE p.clause = %d) AS %s WHERE %s.rowid = %s.merge_trid",
                            t, clause.assignments(), MATCHED_PAIRS, SOURCE_ROWS, SOURCE_ROW_ID, position, SOURCE_ALIAS,
                            t, SOURCE_ALIAS));
                } else {
                    updates.add(
                            String.format("UPDATE %s SET %s WHERE %s.rowid IN (SELECT trid FROM %s WHERE clause = %d)",
                                    t, clause.assignments(), t, plan, position));
                }
                break;
            case INSERT:
                inserts.add(String.format("INSERT INTO %s (%s) SELECT %s %s", t, String.join(", ", clause.columns),
                        String.join(", ", clause.values), unmatchedSourceRows));
                break;
            case INSERT_BY_NAME:
                String sourceColumns = clause.columns.stream().map(c -> SOURCE_ALIAS + "." + c)
                        .collect(Collectors.joining(", "));
                inserts.add(String.format("INSERT INTO %s (%s) SELECT %s %s", t, String.join(", ", clause.columns),
                        sourceColumns, unmatchedSourceRows));
                break;
            case DO_NOTHING:
                break;
            default:
                throw new AssertionError(clause.action);
            }
        }
        // Deleting first, then updating and finally inserting keeps unique keys free for the rows that reuse them.
        List<String> statements = new ArrayList<>(deletes);
        statements.addAll(updates);
        statements.addAll(inserts);
        return statements;
    }

}
