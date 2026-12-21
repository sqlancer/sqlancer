package sqlancer.hsqldb.gen;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import sqlancer.MainOptions;
import sqlancer.Randomly;
import sqlancer.hsqldb.HSQLDBProvider.HSQLDBGlobalState;
import sqlancer.hsqldb.HSQLDBSchema.HSQLDBCompositeDataType;
import sqlancer.hsqldb.HSQLDBSchema.HSQLDBDataType;
import sqlancer.hsqldb.ast.HSQLDBBinaryOperation;
import sqlancer.hsqldb.ast.HSQLDBExpression;
import sqlancer.hsqldb.gen.HSQLDBExpressionGenerator.HSQLDBDBBinaryArithmeticOperator;

public class HSQLDBBinaryArithmeticOperatorTest {

    @Test
    void testBinaryArithmeticOperatorsAreGenerated() {
        HSQLDBGlobalState state = new HSQLDBGlobalState();
        state.setMainOptions(new MainOptions());
        state.setRandomly(new Randomly(1L));

        HSQLDBExpressionGenerator gen = new HSQLDBExpressionGenerator(state);
        HSQLDBCompositeDataType intType = new HSQLDBCompositeDataType(HSQLDBDataType.INTEGER, 0);

        Set<String> arithmeticOps = Arrays.stream(HSQLDBDBBinaryArithmeticOperator.values())
                .map(HSQLDBDBBinaryArithmeticOperator::getTextRepresentation).collect(Collectors.toSet());

        boolean generatedArithmeticOp = false;
        for (int i = 0; i < 100; i++) {
            HSQLDBExpression expr = gen.generateExpression(intType);
            if (expr instanceof HSQLDBBinaryOperation
                    && arithmeticOps.contains(((HSQLDBBinaryOperation) expr).getOperatorRepresentation())) {
                generatedArithmeticOp = true;
                break;
            }
        }
        assertTrue(generatedArithmeticOp,
                "Expected HSQLDBExpressionGenerator to generate HSQLDBDBBinaryArithmeticOperator");
    }

}
