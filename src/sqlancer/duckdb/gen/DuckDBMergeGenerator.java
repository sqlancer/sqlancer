package sqlancer.duckdb.gen;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import sqlancer.Randomly;
import sqlancer.common.query.ExpectedErrors;
import sqlancer.common.query.SQLQueryAdapter;
import sqlancer.duckdb.DuckDBErrors;
import sqlancer.duckdb.DuckDBProvider.DuckDBGlobalState;
import sqlancer.duckdb.DuckDBSchema.DuckDBColumn;
import sqlancer.duckdb.DuckDBSchema.DuckDBTable;
import sqlancer.duckdb.DuckDBToStringVisitor;
import sqlancer.duckdb.ast.DuckDBColumnReference;
import sqlancer.duckdb.ast.DuckDBExpression;
import sqlancer.duckdb.gen.DuckDBExpressionGenerator.DuckDBBinaryComparisonOperator;
import sqlancer.duckdb.gen.DuckDBMergeStatement.ClauseAction;
import sqlancer.duckdb.gen.DuckDBMergeStatement.ClauseKind;
import sqlancer.duckdb.gen.DuckDBMergeStatement.WhenClause;

/**
 * Generates {@code MERGE INTO} statements. The target is a table and the source is any table or view of the schema, the
 * target itself included.
 */
public final class DuckDBMergeGenerator {

    private static final int MAX_CLAUSES = 4;

    private final DuckDBGlobalState globalState;

    public DuckDBMergeGenerator(DuckDBGlobalState globalState) {
        this.globalState = globalState;
    }

    public static SQLQueryAdapter getQuery(DuckDBGlobalState globalState) {
        return new SQLQueryAdapter(new DuckDBMergeGenerator(globalState).generate().asString(), getExpectedErrors());
    }

    public static ExpectedErrors getExpectedErrors() {
        ExpectedErrors errors = new ExpectedErrors();
        DuckDBErrors.addInsertErrors(errors);
        DuckDBErrors.addExpressionErrors(errors);
        return errors;
    }

    public DuckDBMergeStatement generate() {
        DuckDBTable target = globalState.getSchema().getRandomTable(t -> !t.isView());
        DuckDBTable source = globalState.getSchema().getRandomTable();

        List<DuckDBColumn> targetColumns = target.getColumns();
        List<DuckDBColumn> writableColumns = withoutRowid(targetColumns);
        List<DuckDBColumn> sourceColumns = aliasedSourceColumns(source);
        List<DuckDBColumn> bothSides = new ArrayList<>(targetColumns);
        bothSides.addAll(sourceColumns);

        String onCondition = generateOnCondition(writableColumns, sourceColumns, bothSides);

        int nrClauses = (int) Randomly.getNotCachedInteger(1, MAX_CLAUSES + 1);
        List<ClauseKind> kinds = new ArrayList<>();
        for (int i = 0; i < nrClauses; i++) {
            kinds.add(Randomly.fromOptions(ClauseKind.values()));
        }
        List<WhenClause> clauses = new ArrayList<>();
        for (int i = 0; i < nrClauses; i++) {
            ClauseKind kind = kinds.get(i);
            List<DuckDBColumn> visible;
            switch (kind) {
            case MATCHED:
                visible = bothSides;
                break;
            case NOT_MATCHED_BY_TARGET:
                visible = sourceColumns;
                break;
            case NOT_MATCHED_BY_SOURCE:
                visible = targetColumns;
                break;
            default:
                throw new AssertionError(kind);
            }
            // DuckDB rejects a clause that follows an unconditional clause of the same kind, as it would be
            // unreachable. Only the last clause of each kind may therefore omit its condition.
            boolean lastOfKind = kinds.lastIndexOf(kind) == i;
            String condition = null;
            if (!lastOfKind || Randomly.getBoolean()) {
                condition = asString(expressions(visible).generateExpression());
            }
            clauses.add(generateClause(kind, condition, writableColumns, sourceColumns, visible));
        }
        return new DuckDBMergeStatement(target, source.getName(), onCondition, clauses);
    }

    private String generateOnCondition(List<DuckDBColumn> writableColumns, List<DuckDBColumn> sourceColumns,
            List<DuckDBColumn> bothSides) {
        if (Randomly.getBooleanWithRatherLowProbability()) {
            return asString(expressions(bothSides).generateExpression());
        }
        // Usually compare a column of each side, as in the typical upsert, so that both matching and non-matching rows
        // are likely.
        DuckDBExpression left = new DuckDBColumnReference(Randomly.fromList(writableColumns));
        DuckDBExpression right = new DuckDBColumnReference(Randomly.fromList(sourceColumns));
        String condition = asString(left) + " " + DuckDBBinaryComparisonOperator.EQUALS.getTextRepresentation() + " "
                + asString(right);
        if (Randomly.getBooleanWithRatherLowProbability()) {
            condition = "(" + condition + ") AND (" + asString(expressions(bothSides).generateExpression()) + ")";
        }
        return condition;
    }

    private WhenClause generateClause(ClauseKind kind, String condition, List<DuckDBColumn> writableColumns,
            List<DuckDBColumn> sourceColumns, List<DuckDBColumn> visible) {
        List<String> columns = new ArrayList<>();
        List<String> values = new ArrayList<>();
        ClauseAction action;
        if (kind == ClauseKind.NOT_MATCHED_BY_TARGET) {
            List<String> writableNames = names(writableColumns);
            List<String> sourceNames = names(sourceColumns);
            if (writableNames.containsAll(sourceNames) && Randomly.getBooleanWithRatherLowProbability()) {
                // BY NAME writes the columns that the source has; the others get their default value.
                return new WhenClause(kind, condition, ClauseAction.INSERT_BY_NAME, sourceNames,
                        Collections.emptyList());
            }
            action = Randomly.getBooleanWithRatherLowProbability() ? ClauseAction.DO_NOTHING : ClauseAction.INSERT;
        } else {
            action = Randomly.fromOptions(ClauseAction.UPDATE, ClauseAction.UPDATE, ClauseAction.DELETE,
                    ClauseAction.DO_NOTHING);
        }
        if (action == ClauseAction.UPDATE || action == ClauseAction.INSERT) {
            List<DuckDBColumn> sourceSide = kind == ClauseKind.NOT_MATCHED_BY_SOURCE ? Collections.emptyList()
                    : sourceColumns;
            for (DuckDBColumn column : Randomly.nonEmptySubset(writableColumns)) {
                columns.add(column.getName());
                values.add(generateValue(sourceSide, visible));
            }
        }
        return new WhenClause(kind, condition, action, columns, values);
    }

    private String generateValue(List<DuckDBColumn> sourceColumns, List<DuckDBColumn> visible) {
        if (!sourceColumns.isEmpty() && Randomly.getBoolean()) {
            // the value of the source row, as in the typical upsert
            return asString(new DuckDBColumnReference(Randomly.fromList(sourceColumns)));
        }
        DuckDBExpressionGenerator gen = expressions(visible);
        if (Randomly.getBooleanWithRatherLowProbability()) {
            return asString(gen.generateExpression());
        }
        return asString(gen.generateConstant());
    }

    private DuckDBExpressionGenerator expressions(List<DuckDBColumn> columns) {
        return new DuckDBExpressionGenerator(globalState).setColumns(columns);
    }

    private static String asString(DuckDBExpression expression) {
        return DuckDBToStringVisitor.asString(expression);
    }

    private static List<String> names(List<DuckDBColumn> columns) {
        return columns.stream().map(c -> c.getName()).collect(Collectors.toList());
    }

    private static List<DuckDBColumn> withoutRowid(List<DuckDBColumn> columns) {
        return columns.stream().filter(c -> !c.getName().equals("rowid")).collect(Collectors.toList());
    }

    // Copies of the source columns that belong to a table named like the alias of the source, so that references to
    // them are rendered as s.column, also when the source is the target table itself.
    private static List<DuckDBColumn> aliasedSourceColumns(DuckDBTable source) {
        List<DuckDBColumn> columns = new ArrayList<>();
        for (DuckDBColumn column : withoutRowid(source.getColumns())) {
            columns.add(
                    new DuckDBColumn(column.getName(), column.getType(), column.isPrimaryKey(), column.isNullable()));
        }
        DuckDBTable alias = new DuckDBTable(DuckDBMergeStatement.SOURCE_ALIAS, columns, Collections.emptyList(), false);
        for (DuckDBColumn column : columns) {
            column.setTable(alias);
        }
        return columns;
    }

}
