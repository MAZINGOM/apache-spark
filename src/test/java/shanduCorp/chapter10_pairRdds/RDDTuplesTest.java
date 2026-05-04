package shanduCorp.chapter10_pairRdds;

import com.google.common.collect.Iterables;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import scala.Tuple2;

import java.nio.file.Path;
import java.util.stream.Stream;

import static org.assertj.core.util.IterableUtil.iterable;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class RDDTuplesTest {
    private final SparkConf sparkConf = new SparkConf().setMaster("local[*]").setAppName("RDDTuplesTest");

    @ParameterizedTest
    @MethodSource("getFilePaths")
    @DisplayName("Test mapToPair() method in spark RDD")
    void testMapToPairInSparkRDD(String testFilePath) {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRdd = sparkContext.textFile(testFilePath);

            System.out.println("Total lines in file " + myRdd.count());

            JavaPairRDD<Integer, String> pairRDD = myRdd.mapToPair(line -> new Tuple2<>(line.length(), line));

            assertEquals(myRdd.count(), pairRDD.count());

            pairRDD.take(5).forEach(System.out::println);
            System.out.println("------------------------------");

        }
    }


    @ParameterizedTest
    @MethodSource("getFilePaths")
    @DisplayName("Test mapToPair() method in spark RDD")
    void testReduceByKeyInSparkRDD(String testFilePath) {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRdd = sparkContext.textFile(testFilePath);

            System.out.println("Total lines in file " + myRdd.count());

            JavaPairRDD<Integer, Long> pairRDD = myRdd.mapToPair(line -> new Tuple2<>(line.length(), 1L));

            assertEquals(myRdd.count(), pairRDD.count());

            JavaPairRDD<Integer, Long> reduceByKeyCounts = pairRDD.reduceByKey(Long::sum);

            reduceByKeyCounts.take(5).forEach(tuple -> System.out.println("Total lines in file " + tuple._1 + " " + tuple._2));
            System.out.println("------------------------------");

        }
    }

    @ParameterizedTest
    @MethodSource("getFilePaths")
    @DisplayName("Test groupBy() method in Spark RDD")
    void testGroupByKeyInSparkRDD(String testFilePath) {

        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRdd = sparkContext.textFile(testFilePath);

            System.out.println("Total lines in file " + myRdd.count());

            JavaPairRDD<Integer, Long> pairRDD = myRdd.mapToPair(line -> new Tuple2<>(line.length(), 1L));

            assertEquals(myRdd.count(), pairRDD.count());

            final var count = pairRDD.groupByKey();

            count.take(5).forEach(tuple -> System.out.println("Total lines in file " + tuple._1 + " " + Iterables.size(tuple._2)));
            System.out.println("------------------------------");

        }
    }


    @ParameterizedTest
    @MethodSource("getFilePaths")
    @DisplayName("Test Distinct() method in Spark RDD")
    void testDistinctInSparkRDD(String testFilePath) {

        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var myRdd = sparkContext.textFile(testFilePath);

            System.out.println("Total unique lines in file " + myRdd.count());

            final var pairRDD = myRdd.mapToPair(line -> new Tuple2<>(line, line.length()));

            assertEquals(myRdd.count(), pairRDD.count());

            final var uniqureWords = pairRDD.distinct();
            System.out.println("Total lines in file " + uniqureWords.count());

            uniqureWords.take(5).forEach(tuple -> System.out.println("Total lines in file " + tuple._1));

            System.out.println("------------------------------");

        }
    }


    private static Stream<Arguments> getFilePaths() {
        return Stream.of(Arguments.of(Path.of("src", "test", "resources", "1000words.txt").toString()), Arguments.of(Path.of("src", "test", "resources", "wordslist.txt.gz").toString())

        );
    }
}
