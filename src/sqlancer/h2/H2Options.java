package sqlancer.h2;

import java.util.List;

import com.beust.jcommander.Parameter;
import com.beust.jcommander.Parameters;

import sqlancer.DBMSSpecificOptions;

@Parameters(commandDescription = "H2")
public class H2Options implements DBMSSpecificOptions<H2OracleFactory> {

    @Parameter(names = "--oracle")
    public List<H2OracleFactory> oracle = List.of(H2OracleFactory.TLP_WHERE);

    @Override
    public List<H2OracleFactory> getTestOracleFactory() {
        return oracle;
    }

}
