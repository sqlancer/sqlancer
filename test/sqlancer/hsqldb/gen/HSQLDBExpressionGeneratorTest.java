package sqlancer.hsqldb.gen;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;

import org.junit.jupiter.api.Test;

import sqlancer.MainOptions;
import sqlancer.Randomly;
import sqlancer.hsqldb.HSQLDBProvider.HSQLDBGlobalState;
import sqlancer.hsqldb.HSQLDBSchema.HSQLDBColumn;
import sqlancer.hsqldb.HSQLDBSchema.HSQLDBCompositeDataType;
import sqlancer.hsqldb.HSQLDBSchema.HSQLDBDataType;
import sqlancer.hsqldb.HSQLDBToStringVisitor;
import sqlancer.hsqldb.ast.HSQLDBColumnReference;
import sqlancer.hsqldb.ast.HSQLDBExpression;

public class HSQLDBExpressionGeneratorTest {

    @Test
    void testCanGenerateColumnOfMatchingDataType() {
        HSQLDBGlobalState state = new HSQLDBGlobalState();
        state.setMainOptions(new MainOptions());
        state.setRandomly(new Randomly(1L));

        HSQLDBColumn intCol = new HSQLDBColumn("c0", null, new HSQLDBCompositeDataType(HSQLDBDataType.INTEGER, 0));
        HSQLDBExpressionGenerator gen = new HSQLDBExpressionGenerator(state);
        gen.setColumns(Collections.singletonList(intCol));

        HSQLDBCompositeDataType distinctIntType = new HSQLDBCompositeDataType(HSQLDBDataType.INTEGER, 0);
        HSQLDBCompositeDataType varcharType = new HSQLDBCompositeDataType(HSQLDBDataType.VARCHAR, 4);

        assertTrue(gen.canGenerateColumnOfType(distinctIntType));
        assertFalse(gen.canGenerateColumnOfType(varcharType));

        HSQLDBExpression colExpr = gen.generateColumn(distinctIntType);
        HSQLDBColumnReference colRef = assertInstanceOf(HSQLDBColumnReference.class, colExpr);
        assertEquals(intCol, colRef.getColumn());

        boolean generatedColumnInExpression = false;
        for (int i = 0; i < 100; i++) {
            HSQLDBExpression expr = gen.generateExpression(distinctIntType);
            if (HSQLDBToStringVisitor.asString(expr).contains("c0")) {
                generatedColumnInExpression = true;
                break;
            }
        }
        assertTrue(generatedColumnInExpression, "Expected generated expressions to reference column c0");
    }

}
