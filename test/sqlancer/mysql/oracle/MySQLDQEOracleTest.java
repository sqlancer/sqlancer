package sqlancer.mysql.oracle;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Collections;

import org.junit.jupiter.api.Test;

import sqlancer.Randomly;
import sqlancer.mysql.MySQLGlobalState;
import sqlancer.mysql.MySQLSchema;
import sqlancer.mysql.MySQLSchema.MySQLColumn;
import sqlancer.mysql.MySQLSchema.MySQLDataType;
import sqlancer.mysql.MySQLSchema.MySQLTable;
import sqlancer.mysql.MySQLSchema.MySQLTables;

public class MySQLDQEOracleTest {

    private static final class TestMySQLGlobalState extends MySQLGlobalState {
        void initSchema(MySQLSchema schema) {
            setSchema(schema);
        }
    }

    @Test
    void testOrderByAndLimitDoNotLeakAcrossIterations() {
        MySQLColumn c0 = new MySQLColumn("c0", MySQLDataType.INT, false, 0, 0);
        MySQLTable t0 = new MySQLTable("t0", Collections.singletonList(c0), Collections.emptyList(),
                MySQLTable.MySQLEngine.INNO_DB);
        c0.setTable(t0);

        MySQLColumn c1 = new MySQLColumn("c1", MySQLDataType.INT, false, 0, 0);
        MySQLTable t1 = new MySQLTable("t1", Collections.singletonList(c1), Collections.emptyList(),
                MySQLTable.MySQLEngine.INNO_DB);
        c1.setTable(t1);

        TestMySQLGlobalState state = new TestMySQLGlobalState();
        state.initSchema(new MySQLSchema(Arrays.asList(t0, t1)));

        MySQLDQEOracle oracle = new MySQLDQEOracle(state);
        new Randomly(1L);

        MySQLTables onlyT0 = new MySQLTables(Collections.singletonList(t0));
        MySQLTables onlyT1 = new MySQLTables(Collections.singletonList(t1));
        MySQLTables bothTables = new MySQLTables(Arrays.asList(t0, t1));

        boolean triggeredOrderByOnT0 = false;
        for (int i = 0; i < 1000; i++) {
            String selectT0 = oracle.generateSelectStatement(onlyT0, "t0", "1");
            if (selectT0.contains("ORDER BY")) {
                triggeredOrderByOnT0 = true;
                break;
            }
        }
        assertTrue(triggeredOrderByOnT0, "Expected ORDER BY to be generated for single-table t0");

        // Subsequent single-table iterations on t1 must never reference t0 columns
        boolean sawT1WithoutOrderBy = false;
        for (int i = 0; i < 200; i++) {
            String selectT1 = oracle.generateSelectStatement(onlyT1, "t1", "1");
            String updateT1 = oracle.generateUpdateStatement(onlyT1, "t1", "1");
            String deleteT1 = oracle.generateDeleteStatement("t1", "1");

            assertFalse(selectT1.contains("t0."), "SELECT on t1 leaked t0 column: " + selectT1);
            assertFalse(updateT1.contains("t0."), "UPDATE on t1 leaked t0 column: " + updateT1);
            assertFalse(deleteT1.contains("t0."), "DELETE on t1 leaked t0 column: " + deleteT1);
            if (!selectT1.contains("ORDER BY")) {
                sawT1WithoutOrderBy = true;
            }
        }
        assertTrue(sawT1WithoutOrderBy, "Expected ORDER BY state to reset on subsequent iterations");

        // Subsequent multi-table iterations must never emit ORDER BY or LIMIT
        String selectBoth = oracle.generateSelectStatement(bothTables, "t0,t1", "1");
        String updateBoth = oracle.generateUpdateStatement(bothTables, "t0,t1", "1");
        String deleteBoth = oracle.generateDeleteStatement("t0,t1", "1");

        assertFalse(selectBoth.contains("ORDER BY"), "Multi-table SELECT should not have ORDER BY: " + selectBoth);
        assertFalse(selectBoth.contains("LIMIT"), "Multi-table SELECT should not have LIMIT: " + selectBoth);
        assertFalse(updateBoth.contains("ORDER BY"), "Multi-table UPDATE should not have ORDER BY: " + updateBoth);
        assertFalse(updateBoth.contains("LIMIT"), "Multi-table UPDATE should not have LIMIT: " + updateBoth);
        assertFalse(deleteBoth.contains("ORDER BY"), "Multi-table DELETE should not have ORDER BY: " + deleteBoth);
        assertFalse(deleteBoth.contains("LIMIT"), "Multi-table DELETE should not have LIMIT: " + deleteBoth);
    }

}
