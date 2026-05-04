package za.co.shanduCorp.FnbAssessment;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;

public final class CustomerContactPipeline {

    private static final Logger LOG = LoggerFactory.getLogger(CustomerContactPipeline.class);

    private static final String CUSTOMER_CSV_PATH     = Path.of("src", "main", "resources", "customer.csv").toString();
    private static final String CONTACTS_CSV_PATH = Path.of("src", "main", "resources", "contacts.csv").toString();
    private static final String PARQUET_OUT_PATH  = Path.of("src", "main", "resources", "customer_contact.parquet").toString();

    private final SparkSession spark;

    public CustomerContactPipeline(final SparkSession spark) {
        this.spark = spark;
    }

    public void run() {
        LOG.info("Pipeline started");

        // Step 1 — Load
        LOG.info("Step 1: Loading CSV files");
        final var dataDF     = CustomerContactLoader.loadCsv(spark, CUSTOMER_CSV_PATH);
        final var contactsDF = CustomerContactLoader.loadCsv(spark, CONTACTS_CSV_PATH);
        logDataFrame("dataDF", dataDF);
        logDataFrame("contactsDF", contactsDF);

        // Step 2 — Join
        LOG.info("Step 2: Joining dataDF and contactsDF on 'id'");
        final var customerContact = CustomerContactTransformer.join(dataDF, contactsDF);
        logDataFrame("customer_contact (joined)", customerContact);

        // Step 3 — Transform
        LOG.info("Step 3: Adding calculated columns max_age, ave_age, median_age");
        final var customerContactFinal = CustomerContactTransformer.addCalculatedColumns(customerContact);
        logDataFrame("customer_contact (final)", customerContactFinal);

        // Step 4 — Persist
        LOG.info("Step 4: Writing to Parquet");
        CustomerContactRepository.saveAsParquet(customerContactFinal, PARQUET_OUT_PATH);

        // Step 5 — Verify
        LOG.info("Step 5: Verifying Parquet output");
        final var parquetDF = CustomerContactRepository.readParquet(spark, PARQUET_OUT_PATH);
        logDataFrame("customer_contact (parquet)", parquetDF);
        LOG.info("Total records in Parquet: {}", parquetDF.count());

        LOG.info("Pipeline completed successfully");
    }

    private void logDataFrame(final String name, final Dataset<Row> df) {
        LOG.info("DataFrame [{}] — record count: {}", name, df.count());
        df.show(false);
        df.printSchema();
    }
}