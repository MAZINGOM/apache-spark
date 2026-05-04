package za.co.shanduCorp.FnbAssessment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FnbMain {

    private static final Logger LOG = LoggerFactory.getLogger(FnbMain.class);

    private FnbMain() {}

    public static void main(String[] args) {
        LOG.info("Starting Customer Contact Application");

        try (final var spark = SparkSessionFactory.create("CustomerContactPipeline")) {
            spark.sparkContext().setLogLevel("ERROR");
            new CustomerContactPipeline(spark).run();
        } catch (final Exception e) {
            LOG.error("Pipeline failed with error: {}", e.getMessage(), e);
            System.exit(1);
        }

        LOG.info("Customer Contact Application finished");
    }
}


