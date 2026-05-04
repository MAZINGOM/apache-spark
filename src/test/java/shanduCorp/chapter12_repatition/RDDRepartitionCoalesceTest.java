package shanduCorp.chapter12_repatition;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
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

public class RDDRepartitionCoalesceTest {

    private final SparkConf sparkConf = new SparkConf().setAppName("RDDRepartitionCoalesceTest").setMaster("local[*]");


    private static final List<Double> data = new ArrayList<>();
    private final int noOfIterations = 10;


    @BeforeAll
    static void beforeAll() {
        final var dataSize = 1_000_000;
        for (int i = 0; i < dataSize; i++) {
            data.add(100 * ThreadLocalRandom.current().nextDouble() + 47);
        }
        assertEquals(dataSize, data.size());
    }


    private void  benchMark(final JavaRDD<Double> myRdd,final String operation) {
        final var start = Instant.now();
        for (int i = 0; i < noOfIterations; i++) {
            final  var sum = myRdd.reduce(Double::sum);
            System.out.println("[Spark RDD ]" + operation + " " + sum);
        }

        final long timeElasped = Duration.between(start, Instant.now()).toMillis();
        System.out.println("[Spark RDD ]" + operation + "time taken  " + timeElasped+ " ms "+ myRdd.getNumPartitions());

        System.out.println("------------------------------------------------------------------------------");
    }


    @Test
    @DisplayName("Test repartition() in Spark RDD")
    void testRepartitionInSparkRDD() {
        try(final var  sparkContext = new JavaSparkContext(sparkConf)) {
            System.out.println("[Repartition] defaultMinPartitions = " + sparkContext.defaultMinPartitions()+" [Repartition] defaultMinPartitions  "+
                    sparkContext.defaultParallelism());

            System.out.println("---------------------------------------------");
           final JavaRDD<Double> myRdd =  sparkContext.parallelize(data,14);

           benchMark(myRdd,"repartition");
           benchMark(myRdd.repartition(28),"Repartition");
           benchMark(myRdd.repartition(7),"Repartition");
        }
    }


    @Test
    @DisplayName("Test coalesce() in Spark RDD")
    void testCoalesceInSparkRDD() {
        try(final var  sparkContext = new JavaSparkContext(sparkConf)) {
            System.out.println("[Coalesce] defaultMinPartitions = "
                    + sparkContext.defaultMinPartitions()+
                    " [Coalesce] defaultMinPartitions  "+
                    sparkContext.defaultParallelism());

            System.out.println("---------------------------------------------");
            final JavaRDD<Double> myRdd =  sparkContext.parallelize(data,14);

            benchMark(myRdd,"Coalesce");
            benchMark(myRdd.coalesce(28),"Coalesce");// this will still be 14
            benchMark(myRdd.coalesce(7),"Coalesce");
        }
    }
}
