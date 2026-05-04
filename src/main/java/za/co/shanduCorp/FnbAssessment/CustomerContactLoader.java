package za.co.shanduCorp.FnbAssessment;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

public final class CustomerContactLoader {

    private static final String HEADER       = "header";
    private static final String INFER_SCHEMA = "inferSchema";

    private CustomerContactLoader() {}

    public static Dataset<Row> loadCsv(final SparkSession spark, final String path) {
        return spark.read()
                .option(HEADER, "true")
                .option(INFER_SCHEMA, "true")
                .csv(path);
    }
}
