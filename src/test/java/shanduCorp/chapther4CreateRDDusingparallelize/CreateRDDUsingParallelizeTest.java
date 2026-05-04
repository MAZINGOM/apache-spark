package shanduCorp.chapther4CreateRDDusingparallelize;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class CreateRDDUsingParallelizeTest {

    private final SparkConf sparkConf = new SparkConf().setAppName("CreateRDDUsingParallelizeTest").setMaster("local[*]");

    @Test
    @DisplayName("create an empty RDD with No Partition In Spark")
    void createAnEmptyRDDWithNoPartitionInSpark() {

        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var emptyRDD = sparkContext.emptyRDD();
            System.out.println(emptyRDD);
            System.out.printf("Number of partitions: %d%n", emptyRDD.getNumPartitions());
        }
    }

    @Test
    @DisplayName("create an empty RDD with default Partition In Spark")
    void createAnEmptyRDDWithDefaultPartitionInSpark() {

        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var emptyRDD = sparkContext.parallelize(List.of());
            System.out.println(emptyRDD);
            System.out.printf("Number of partitions: %d%n", emptyRDD.getNumPartitions());
        }
    }

    @Test
    @DisplayName("create a Spark  RDD from Java Collection  using Parallelize mthod")
    void createSparkRDDUsingParallelizeMethod() {

        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var  data = Stream.iterate(1, n -> n + 1)
                                 .limit(8L)
                                 .collect(Collectors.toList());

            final var myRDD = sparkContext.parallelize(data);
            System.out.println(myRDD);
            System.out.printf("Number of partitions: %d%n", myRDD.getNumPartitions());
            System.out.printf("Total element  in RDD: %d%n", myRDD.count());
            System.out.println("Elements of RDD: ");
            myRDD.collect().forEach(System.out::println);

            // reduce operations
            final var max = myRDD.reduce(Integer::max);
            final var min = myRDD.reduce(Integer::min);
            final var sum = myRDD.reduce(Integer::sum);

            System.out.printf("MAX->%d, MIN->%d, SUM->%d%n", max, min, sum);

        }
    }

    @Test
    @DisplayName("create a Spark  RDD from Java Collection  using Parallelize mthod with given Partitions")
    void createSparkRDDUsingParallelizeMethodWithGivenPartitions() {

        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final var  data = Stream.iterate(1, n -> n + 1)
                                 .limit(8L)
                                 .collect(Collectors.toList());

            final var myRDD = sparkContext.parallelize(data,16);
            System.out.println(myRDD);
            System.out.printf("Number of partitions: %d%n", myRDD.getNumPartitions());
            System.out.printf("Total element  in RDD: %d%n", myRDD.count());
            System.out.println("Elements of RDD: ");
            myRDD.collect().forEach(System.out::println);

            // reduce operations
            final var max = myRDD.reduce(Integer::max);
            final var min = myRDD.reduce(Integer::min);
            final var sum = myRDD.reduce(Integer::sum);

            System.out.printf("MAX->%d, MIN->%d, SUM->%d%n", max, min, sum);

        }
    }
}
