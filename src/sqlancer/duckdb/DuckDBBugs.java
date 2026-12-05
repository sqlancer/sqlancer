package sqlancer.duckdb;

public final class DuckDBBugs {

    // DuckDB 1.3.0 reports that a primary key column does not exist when trying to drop it
    public static boolean bugDropPrimaryKeyColumn = true;

    private DuckDBBugs() {
    }

}
