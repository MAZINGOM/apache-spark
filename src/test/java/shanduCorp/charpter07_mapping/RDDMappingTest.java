package shanduCorp.charpter07_mapping;


import org.apache.commons.lang3.RandomStringUtils;
import org.apache.spark.SparkConf;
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

public class RDDMappingTest {

    private final SparkConf sparkConf = new SparkConf().setAppName("RDDMappingTest").setMaster("local[*]");

    private static final List<String> data = new ArrayList<>();

    private final int noOfIterations = 10;


    @BeforeAll
    static void beforeAll() {
        final var dataSize = 100_000;
        for (int i = 0; i < dataSize; i++) {
            data.add(RandomStringUtils.randomAscii(ThreadLocalRandom.current().nextInt(10)));
        }
        assertEquals(dataSize, data.size());
    }


    @Test
    @DisplayName("Test map operation using Spark RDD count Method")
    void testMapOperationsUsingSparkRDDCountMethod() {
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data);
            final Instant start = Instant.now();
            for (int i = 0; i < noOfIterations; i++) {
                final var strLength = myRDD.map(String::length)
                                         .count();

                assertEquals(data.size(), strLength);
            }
            final long timeElapsed = (Duration.between(start, Instant.now()).toMillis()) / 10;

            System.out.println("[Spark RDD]  count() method  time taken: " + timeElapsed + " ms");
        }
    }

    @Test
    @DisplayName("Test map operation using Spark RDD collect Method")
    void testMapOperationsUsingSparkRDDCollectMethod() {
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data);
            final Instant start = Instant.now();
            for (int i = 0; i < noOfIterations; i++) {
                final var strLength = myRDD.map(String::length)
                                         .collect();

                assertEquals(data.size(), strLength.size());
            }
            final long timeElapsed = (Duration.between(start, Instant.now()).toMillis()) / 10;

            System.out.println("[Spark RDD]  collect() method  time taken: " + timeElapsed + " ms");
        }
    }

    @Test
    @DisplayName("Test map operation using Spark RDD Map Reduce Method")
    void testMapOperationsUsingSparkRDDMapReduceMethod() {
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data);
            final Instant start = Instant.now();
            for (int i = 0; i < noOfIterations; i++) {
                final var strLength = myRDD.map(String::length)
                                            .map(v->1L)
                                            .reduce(Long::sum);

                assertEquals(data.size(), strLength);
            }
            final long timeElapsed = (Duration.between(start, Instant.now()).toMillis()) / 10;

            System.out.println("[Spark RDD]  reduce() method  time taken: " + timeElapsed + " ms");
        }
    }

}
