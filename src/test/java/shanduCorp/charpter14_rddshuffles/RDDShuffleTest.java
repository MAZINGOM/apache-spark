/*
package shanduCorp.charpter14_rddshuffles;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import scala.Tuple2;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RDDShuffleTest {

    @Test
    @DisplayName("Test shuffle operation in Spark RDD")
    void testShuffleOperationInSparkRDD() {
        final  var conf = new SparkConf().setMaster("local[*]").setAppName("RDDShuffleTest");

        try (final  var sc = new JavaSparkContext(conf)) {
            final String testFilePath = Path.of("src","test","resources","magna-carta.txt.gz").toString();

            final var initialRdd = sc.textFile(testFilePath);
            System.out.println("Initial RDD Partition count: "+ initialRdd.getNumPartitions());


           final JavaRDD<String>  repartitionRdd = initialRdd.repartition(3); // shuffle
            System.out.println("After Reparation RDD  COUNT  : "+ repartitionRdd.getNumPartitions());

            assertEquals(3,repartitionRdd.getNumPartitions());


            final  var countsRdd = repartitionRdd
                                   .mapToPair(word -> new Tuple2<>(word, 1L))
                                   .reduceByKey(Long::sum); //shuffle

            countsRdd.take(10).forEach(System.out::println);
        }
    }
}
*/
