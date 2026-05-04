package shanduCorp.chapter08_rddprinting;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class RDDPrinitingTest {

    private final SparkConf sparkConf = new SparkConf().setMaster("local[*]").setAppName("RDDPrinitingTest");

    private static List<Double> data = new ArrayList<>();

    @BeforeAll
    public static void beforeAll() {
        final var dataSize = 20;
        for (int i = 0; i < dataSize; i++) {
            data.add(100 * ThreadLocalRandom.current().nextDouble() + 47);
        }
        assertEquals(dataSize, data.size());
    }


    @Test
    @DisplayName("Test printing Spark RDD   elements using foreach() only")
    public void testRDDPrinitingSparkRDDElementsUsingOnlyForeach() {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data);
            final Throwable excecption = assertThrows(org.apache.spark.SparkException.class,
                    ()-> myRDD.foreach(System.out::println));

            assertEquals(excecption.getMessage(),"Task not serializable");
        }
    }

    @Test
    @DisplayName("Test printing Spark RDD   elements using foreach() with Collect()")
    public void testRDDPrinitingSparkRDDElementsUsingForeachAndCollect() {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data);

            final Instant start  = Instant.now();
            myRDD.collect().forEach(System.out::println);
            final  long timeElasped = Duration.between(start, Instant.now()).toMillis();

            System.out.println("[Spark RDD] printing all - time " + timeElasped + " ms");
        }
    }

    @Test
    @DisplayName("Test printing Spark RDD   elements using foreach() with tak()")
    public void testRDDPrinitingSparkRDDElementsUsingForeachAndTake() {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data);

            final Instant start  = Instant.now();
            myRDD.take(10).forEach(System.out::println);
            final  long timeElasped = Duration.between(start, Instant.now()).toMillis();

            System.out.println("[Spark RDD] printing first 10  - time " + timeElasped + " ms");
        }
    }
}
