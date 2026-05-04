package za.co.shanduCorp.FnbAssessment;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import static org.apache.spark.sql.functions.*;

public class CustomerContactTransformer {

    private static final String COL_ID         = "id";
    private static final String COL_AGE        = "age";
    private static final String COL_DELIVERY   = "delivery";
    private static final String COL_MAX_AGE    = "max_age";
    private static final String COL_AVE_AGE    = "ave_age";
    private static final String COL_MEDIAN_AGE = "median_age";
    private static final String DELIVERY_YES   = "yes";
    private static final int    MEDIAN_ACCURACY = 1_000_000;

    private CustomerContactTransformer() {}

    public static Dataset<Row> join(
            final Dataset<Row> dataDF,
            final Dataset<Row> contactsDF) {
        return dataDF.join(contactsDF, COL_ID);
    }

    public static Dataset<Row> addCalculatedColumns(final Dataset<Row> customerContact) {
        final int    maxAge    = calculateMaxAge(customerContact);
        final double aveAge    = calculateAveAge(customerContact);
        final int    medianAge = calculateMedianAge(customerContact);

        return customerContact
                .withColumn(COL_MAX_AGE,    lit(maxAge))
                .withColumn(COL_AVE_AGE,    lit(aveAge))
                .withColumn(COL_MEDIAN_AGE, lit(medianAge));
    }

    private static int calculateMaxAge(final Dataset<Row> df) {
        return df.filter(col(COL_DELIVERY).equalTo(DELIVERY_YES))
                .agg(max(col(COL_AGE)))
                .first()
                .getInt(0);
    }

    private static double calculateAveAge(final Dataset<Row> df) {
        return df.agg(avg(col(COL_AGE)))
                .first()
                .getDouble(0);
    }

    private static int calculateMedianAge(final Dataset<Row> df) {
        return df.agg(percentile_approx(col(COL_AGE), lit(0.5), lit(MEDIAN_ACCURACY)))
                .first()
                .getInt(0);
    }
}
