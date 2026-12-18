package sqlancer.mysql.ast;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

import sqlancer.mysql.ast.MySQLComputableFunction.MySQLFunction;

public class MySQLComputableFunctionTest {

    @Test
    void testGetExpectedValueReturnsNullWhenArgumentExpectedValueIsNull() {
        MySQLExpression nullExpectedExpr = new MySQLExpression() {
            @Override
            public MySQLConstant getExpectedValue() {
                return null;
            }
        };
        MySQLComputableFunction fn = new MySQLComputableFunction(MySQLFunction.BIT_COUNT, nullExpectedExpr);
        assertNull(fn.getExpectedValue());
    }

    @Test
    void testGetExpectedValueWithConstantArgument() {
        MySQLComputableFunction fn = new MySQLComputableFunction(MySQLFunction.BIT_COUNT,
                MySQLConstant.createIntConstant(7));
        assertEquals(3L, fn.getExpectedValue().getInt());
    }

}
