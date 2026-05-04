package shanduCorp.FnbAssessment;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.classic.SparkSession;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.apache.spark.sql.functions.*;

public class RDDDataFrameTest {

    private final SparkConf sparkConf = new SparkConf().setAppName("RDDExtenalDataSets").setMaster("local[*]");

    @Test
    @DisplayName("Test loading csv file into Spark RDD ")
    void testLoadingCSVFileIntoSparkRDD() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        // Load data.csv
        final var dataCSVPath = Path.of("src", "test", "resources", "customer.csv").toString();
        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(dataCSVPath);

        System.out.println("=== DataFrame 1: customer.csv ===");
        dataDF.show();
        System.out.println("Schema:");
        dataDF.printSchema();

        // Load contacts.csv
        final var contactsCSVPath = Path.of("src", "test", "resources", "contacts.csv").toString();
        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(contactsCSVPath);

        System.out.println("=== DataFrame 2: contacts.csv ===");
        contactsDF.show();
        System.out.println("Schema:");
        contactsDF.printSchema();

        spark.stop();
    }

    @Test
    @DisplayName("Test join csv file into Spark RDD ")
    void testJoinCSVFileIntoSparkRDD() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "customer.csv").toString());

        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "contacts.csv").toString());

        final var joinedDF = dataDF.join(contactsDF, "id");

        System.out.println("=== Joined DataFrame ===");
        joinedDF.show(false); // false = don't truncate long addresses
        System.out.println("Total records: " + joinedDF.count());

        spark.stop();
    }


    @Test
    @DisplayName("Test joining data and contacts DataFrames into customer_contact")
    void testJoiningDataFramesIntoCustomerContact() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        // Load data.csv
        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "customer.csv").toString());

        System.out.println("=== DataFrame 1: dataDF ===");
        dataDF.show(false);

        // Load contacts.csv
        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "contacts.csv").toString());

        System.out.println("=== DataFrame 2: contactsDF ===");
        contactsDF.show(false);

        // Join both DataFrames on column 'id' → customer_contact
        final var customer_contact = dataDF.join(contactsDF, "id");

        System.out.println("=== Joined DataFrame: customer_contact ===");
        customer_contact.show(false);
        System.out.println("Schema:");
        customer_contact.printSchema();
        System.out.println("Total records: " + customer_contact.count());

        spark.stop();
    }


    @Test
    @DisplayName("Test joining DataFrames and adding max_age column")
    void testJoiningDataFramesAndAddingMaxAge() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        // Load data.csv
        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "customer.csv").toString());

        // Load contacts.csv
        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "contacts.csv").toString());

        // Join both DataFrames on 'id'
        final var customer_contact = dataDF.join(contactsDF, "id");

        // Calculate max age of customers opting for delivery (delivery = "yes")
        final var maxAge = customer_contact
                .filter(col("delivery").equalTo("yes"))
                .agg(max(col("age")))
                .first()
                .getInt(0);

        // Add max_age as a new column to the customer_contact DataFrame
        final var customer_contact_with_max_age = customer_contact
                .withColumn("max_age", lit(maxAge));

        System.out.println("=== customer_contact with max_age column ===");
        customer_contact_with_max_age.show(false);
        System.out.println("Schema:");
        customer_contact_with_max_age.printSchema();

        spark.stop();
    }


    @Test
    @DisplayName("Test joining DataFrames and adding max_age and ave_age columns")
    void testJoiningDataFramesAndAddingAgeColumns() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        // Load data.csv
        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "customer.csv").toString());

        // Load contacts.csv
        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "contacts.csv").toString());

        // Join both DataFrames on 'id'
        final var customer_contact = dataDF.join(contactsDF, "id");

        // Calculate max age of customers opting for delivery (delivery = "yes")
        final var maxAge = customer_contact
                .filter(col("delivery").equalTo("yes"))
                .agg(max(col("age")))
                .first()
                .getInt(0);

        // Calculate average age of ALL customers
        final var aveAge = customer_contact
                .agg(avg(col("age")))
                .first()
                .getDouble(0);

        // Add max_age and ave_age as new columns to the customer_contact DataFrame
        final var customer_contact_with_ages = customer_contact
                .withColumn("max_age", lit(maxAge))
                .withColumn("ave_age", lit(aveAge));

        System.out.println("=== customer_contact with max_age and ave_age columns ===");
        customer_contact_with_ages.show(false);
        System.out.println("Schema:");
        customer_contact_with_ages.printSchema();

        spark.stop();
    }

    @Test
    @DisplayName("Test joining DataFrames and adding max_age, ave_age and median_age columns")
    void testJoiningDataFramesAndAddingAgeMediumColumns() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        // Load data.csv
        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "customer.csv").toString());

        // Load contacts.csv
        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "contacts.csv").toString());

        // Join both DataFrames on 'id'
        final var customer_contact = dataDF.join(contactsDF, "id");

        // Calculate max age of customers opting for delivery (delivery = "yes")
        final var maxAge = customer_contact
                .filter(col("delivery").equalTo("yes"))
                .agg(max(col("age")))
                .first()
                .getInt(0);

        // Calculate average age of ALL customers
        final var aveAge = customer_contact
                .agg(avg(col("age")))
                .first()
                .getDouble(0);

        // Calculate median age of ALL customers using percentile_approx at 50th percentile
        final var medianAge = customer_contact
                .agg(percentile_approx(col("age"), lit(0.5), lit(1000000)))
                .first()
                .getInt(0);

        // Add max_age, ave_age and median_age as new columns
        final var customer_contact_with_ages = customer_contact
                .withColumn("max_age", lit(maxAge))
                .withColumn("ave_age", lit(aveAge))
                .withColumn("median_age", lit(medianAge));

        System.out.println("=== customer_contact with max_age, ave_age and median_age columns ===");
        customer_contact_with_ages.show(false);
        System.out.println("Schema:");
        customer_contact_with_ages.printSchema();

        spark.stop();
    }


    @Test
    @DisplayName("Test joining DataFrames, adding age columns and storing as Parquet")
    void testJoiningDataFramesAndStoringAsParquet() {
        final var spark = SparkSession.builder()
                .config(sparkConf)
                .getOrCreate();

        // Load data.csv
        final var dataDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "customer.csv").toString());

        // Load contacts.csv
        final var contactsDF = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv(Path.of("src", "test", "resources", "contacts.csv").toString());

        // Join both DataFrames on 'id'
        final var customer_contact = dataDF.join(contactsDF, "id");

        // Calculate max age of customers opting for delivery (delivery = "yes")
        final var maxAge = customer_contact
                .filter(col("delivery").equalTo("yes"))
                .agg(max(col("age")))
                .first()
                .getInt(0);

        // Calculate average age of ALL customers
        final var aveAge = customer_contact
                .agg(avg(col("age")))
                .first()
                .getDouble(0);

        // Calculate median age of ALL customers using percentile_approx at 50th percentile
        final var medianAge = customer_contact
                .agg(percentile_approx(col("age"), lit(0.5), lit(1000000)))
                .first()
                .getInt(0);

        // Add max_age, ave_age and median_age as new columns
        final var customer_contact_with_ages = customer_contact
                .withColumn("max_age", lit(maxAge))
                .withColumn("ave_age", lit(aveAge))
                .withColumn("median_age", lit(medianAge));

        System.out.println("=== customer_contact with all calculated columns ===");
        customer_contact_with_ages.show(false);

        // Define Parquet output path
        final var parquetOutputPath = Path.of("src", "test", "resources", "customer_contact.parquet").toString();

        // Write DataFrame to Parquet
        customer_contact_with_ages
                .write()
                .mode(SaveMode.Overwrite)
                .parquet(parquetOutputPath);

        System.out.println("=== Parquet file written to: " + parquetOutputPath + " ===");

        // Read back the Parquet file to verify
        final var parquetDF = spark.read().parquet(parquetOutputPath);
        System.out.println("=== Verifying Parquet file contents ===");
        parquetDF.show(false);
        System.out.println("Schema:");
        parquetDF.printSchema();
        System.out.println("Total records in Parquet: " + parquetDF.count());

        spark.stop();
    }
}
