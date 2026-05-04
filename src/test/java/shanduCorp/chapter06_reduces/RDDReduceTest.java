package shanduCorp.chapter06_reduces;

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

public class RDDReduceTest {

    private final SparkConf sparkConf = new SparkConf().setAppName("RDDReduceTest")
                                                       .setMaster("local[*]");

    private static  final List<Double> data = new ArrayList<>();

    @BeforeAll
    static void setup() {
        final var dataSize = 1_000_000;

        for (int i = 0; i < dataSize; i++) {
            data.add(100 * ThreadLocalRandom.current().nextDouble() + 47);
        }

        assertEquals(dataSize, data.size());
    }

    @Test
    @DisplayName("Test reduce() method in spark RDD")
    void testSparkReduceMethod() {
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data,14);
            final Instant start = Instant.now();

            for (int i = 0 ; i < 10 ; i++) {
               final var  sum =     myRDD.reduce(Double::sum);

                System.out.println("[Spark RDD Reduce] SUM: "+ sum);
            }


            final  long timeElapsed = (Duration.between(start, Instant.now()).toMillis())/10;

            System.out.println("[Spark RDD Aggregate]  time taken: " + timeElapsed + " ms");
        }
    }

    @Test
    @DisplayName("Test Fold() method in spark RDD")
    void testSparkFoldMethod() {
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data,14);
            final Instant start = Instant.now();

            for (int i = 0 ; i < 10 ; i++) {
               final var  sum =     myRDD.fold(0D,Double::sum);

                System.out.println("[Spark RDD Fold] SUM: "+ sum);
            }


            final  long timeElapsed = (Duration.between(start, Instant.now()).toMillis())/10;

            System.out.println("[Spark RDD Aggregate]  time taken: " + timeElapsed + " ms");
        }
    }

    @Test
    @DisplayName("Test Aggregate() method in spark RDD")
    void testSparkAggregateMethod() {
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRDD = sparkContext.parallelize(data,14);
            final Instant start = Instant.now();

            for (int i = 0 ; i < 10 ; i++) {
               final var  sum =     myRDD.aggregate(0D,Double::sum,Double::sum);
               final var  max =     myRDD.aggregate(0D,Double::sum,Double::max);
               final var  min =     myRDD.aggregate(0D,Double::sum,Double::min);

               System.out.println("[Spark RDD Aggregate] SUM: "+ sum);
               System.out.println("[Spark RDD Aggregate] MAX for all partition: "+ max);
               System.out.println("[Spark RDD Aggregate] MIN for all partition: "+ min);
            }


            final  var timeElapsed = (Duration.between(start, Instant.now()).toMillis())/10;

            System.out.println("[Spark RDD Aggregate]  time taken: " + timeElapsed + " ms");
        }
    }
}
