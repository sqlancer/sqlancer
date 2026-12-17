package sqlancer.duckdb.test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import sqlancer.ComparatorHelper;
import sqlancer.IgnoreMeException;
import sqlancer.common.oracle.TestOracle;
import sqlancer.common.query.ExpectedErrors;
import sqlancer.common.query.SQLQueryAdapter;
import sqlancer.common.query.SQLancerResultSet;
import sqlancer.duckdb.DuckDBProvider.DuckDBGlobalState;
import sqlancer.duckdb.DuckDBSchema.DuckDBTable;
import sqlancer.duckdb.gen.DuckDBMergeGenerator;
import sqlancer.duckdb.gen.DuckDBMergeStatement;

/**
 * Tests {@code MERGE INTO} by comparing the state it leaves the target table in with the state that an equivalent
 * sequence of DELETE, UPDATE and INSERT statements leaves it in.
 *
 * <p>
 * Both sides start from the same state and run inside a transaction that is rolled back, so the database is not
 * modified. For the reference side, the matching rows and the WHEN clause that applies to each of them are computed
 * first, on the initial state; the three kinds of statement are then applied to the rows this plan lists, which are
 * located by their rowid. This follows the semantics of MERGE: all conditions and values see the state before the
 * statement, and the first clause whose condition holds decides.
 *
 * <p>
 * The comparison is skipped when a statement of either side fails with an expected error, and when a target row is
 * updated or deleted for more than one source row, for which the result is not well defined.
 */
public class DuckDBMergeOracle implements TestOracle<DuckDBGlobalState> {

    private static final char COLUMN_SEPARATOR = '\u0001';

    private final DuckDBGlobalState state;
    private final ExpectedErrors errors;
    private String lastQueryString;

    public DuckDBMergeOracle(DuckDBGlobalState state) {
        this.state = state;
        this.errors = DuckDBMergeGenerator.getExpectedErrors();
    }

    @Override
    public void check() throws Exception {
        DuckDBMergeStatement merge = new DuckDBMergeGenerator(state).generate();
        lastQueryString = merge.asString();

        List<String> referenceStatements = new ArrayList<>(merge.getPlanStatements());
        referenceStatements.addAll(merge.getApplyStatements());

        List<String> expected = stateAfter(merge.getTarget(), referenceStatements, merge.getAmbiguousRowsQuery(),
                merge.getPlanStatements().size());
        List<String> actual = stateAfter(merge.getTarget(), Collections.singletonList(lastQueryString), null, 0);

        if (!expected.equals(actual)) {
            String reference = referenceStatements.stream().collect(Collectors.joining(";\n", "", ";"));
            state.getState().getLocalState()
                    .log(String.format("-- MERGE:\n%s;\n-- equivalent statements:\n%s", lastQueryString, reference));
            throw new AssertionError(String.format(
                    "MERGE and the equivalent DELETE, UPDATE and INSERT statements leave %s in different states"
                            + " (%d and %d rows)!\n-- MERGE:\n%s;\n-- rows only after MERGE: %s\n"
                            + "-- equivalent statements:\n%s\n-- rows only after the equivalent statements: %s",
                    merge.getTarget().getName(), actual.size(), expected.size(), lastQueryString,
                    difference(actual, expected), reference, difference(expected, actual)));
        }
    }

    /**
     * Executes the statements inside a transaction, reads the rows of the table and rolls the transaction back.
     *
     * @param table
     *            the table whose rows are read
     * @param statements
     *            the statements to execute
     * @param mustYieldZero
     *            a query to run after the first {@code checkAfter} statements; unless it yields 0, the check is
     *            abandoned. May be null.
     * @param checkAfter
     *            the number of statements after which {@code mustYieldZero} runs
     *
     * @return the rows of the table, sorted, so that two states can be compared as multisets
     */
    private List<String> stateAfter(DuckDBTable table, List<String> statements, String mustYieldZero, int checkAfter)
            throws Exception {
        execute("BEGIN");
        try {
            for (int i = 0; i < statements.size(); i++) {
                if (mustYieldZero != null && i == checkAfter && readSingleNumber(mustYieldZero) != 0) {
                    throw new IgnoreMeException();
                }
                execute(statements.get(i));
            }
            return readRows(table);
        } finally {
            new SQLQueryAdapter("ROLLBACK").execute(state);
        }
    }

    private void execute(String statement) throws Exception {
        if (!state.executeStatement(new SQLQueryAdapter(statement, errors))) {
            // an expected error, e.g., of a random expression: nothing to compare
            throw new IgnoreMeException();
        }
    }

    private long readSingleNumber(String query) throws SQLException {
        try (SQLancerResultSet result = new SQLQueryAdapter(query, errors).executeAndGet(state)) {
            if (result == null || !result.next()) {
                throw new IgnoreMeException();
            }
            return result.getLong(1);
        }
    }

    private List<String> readRows(DuckDBTable table) throws SQLException {
        List<String> columns = table.getColumns().stream().map(c -> c.getName()).filter(n -> !n.equals("rowid"))
                .collect(Collectors.toList());
        String query = "SELECT " + String.join(", ", columns) + " FROM " + table.getName();
        if (state.getOptions().logEachSelect()) {
            state.getLogger().writeCurrent(query);
        }
        List<String> rows = new ArrayList<>();
        try (SQLancerResultSet result = new SQLQueryAdapter(query, errors).executeAndGet(state)) {
            if (result == null) {
                throw new IgnoreMeException();
            }
            while (result.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 1; i <= columns.size(); i++) {
                    String value = result.getString(i);
                    row.append(value == null ? "<NULL>" : ComparatorHelper.canonicalizeResultValue(value));
                    row.append(COLUMN_SEPARATOR);
                }
                rows.add(row.toString());
            }
        }
        Collections.sort(rows);
        return rows;
    }

    private static String difference(List<String> rows, List<String> others) {
        List<String> remaining = new ArrayList<>(rows);
        for (String other : others) {
            remaining.remove(other);
        }
        return remaining.stream().limit(5).map(r -> r.replace(COLUMN_SEPARATOR, '|'))
                .collect(Collectors.joining(", ", "[", "]"));
    }

    @Override
    public String getLastQueryString() {
        return lastQueryString;
    }

}
