package za.co.shanduCorp.FnbAssessment;

import org.apache.spark.sql.SparkSession;

public final class SparkSessionFactory {

    private SparkSessionFactory() {}

    public static SparkSession create(final String appName) {
        return SparkSession.builder()
                .appName(appName)
                .master("local[*]")
                .config("spark.sql.shuffle.partitions", "8")
                .config("spark.driver.memory", "2g")
                .getOrCreate();
    }
}
