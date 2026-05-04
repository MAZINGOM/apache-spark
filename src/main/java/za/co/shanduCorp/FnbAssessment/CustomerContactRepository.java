package za.co.shanduCorp.FnbAssessment;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class CustomerContactRepository {

    private static final Logger LOG = LoggerFactory.getLogger(CustomerContactRepository.class);

    private CustomerContactRepository() {}

    public static void saveAsParquet(final Dataset<Row> df, final String outputPath) {
        LOG.info("Writing customer_contact DataFrame to Parquet at: {}", outputPath);
        df.write()
                .mode(SaveMode.Overwrite)
                .parquet(outputPath);
        LOG.info("Successfully written to Parquet: {}", outputPath);
    }

    public static Dataset<Row> readParquet(final SparkSession spark, final String path) {
        LOG.info("Reading Parquet file from: {}", path);
        return spark.read().parquet(path);
    }
}
