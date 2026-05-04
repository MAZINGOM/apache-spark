package shanduCorp.charper15_cachePersist;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.storage.StorageLevel;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.sparkproject.guava.collect.Iterables;
import scala.Tuple2;

import java.nio.file.Path;
import java.time.Instant;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RDDCachePersistenceTest {

    private final SparkConf sparkConf = new SparkConf().setMaster("local[*]")
            .setAppName("RDDCachePersistenceTest");

    private final String testFilePath = Path.of("src", "test", "resources", "magna-carta.txt.gz").toString();

    private final int noOfIteation = 10;


    @Test
    @DisplayName("Test groupByKey() action any cache() or persist()")
    void testGroupByKeyWithoutCacheOrPersist() {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final Instant instant = Instant.now();
            for (int i = 0; i < noOfIteation; i++) {
                final var lines = sparkContext.textFile(testFilePath);
                final var pairRDD = lines.mapToPair(line -> new Tuple2<>(line.length(), line));

                assertEquals(lines.count(), pairRDD.count());

                final var counts = pairRDD.groupByKey();
                counts.take(10).forEach(tuple ->
                {
                    final Integer integer = tuple._1;
                    final int size = Iterables.size(tuple._2);
                });

                pairRDD.count();
            }
            final long timeElapsed = Instant.now().toEpochMilli() - instant.toEpochMilli();// noOfIteration
            System.out.println("------------------------------------------------------------");
            System.out.println("[GroupByKey] Time elapsed: " + timeElapsed + " ms");
        }
    }


    @Test
    @DisplayName("Test groupByKey() action any cache()")
    void testGroupByKeyWithCacheOrPersist() {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final Instant instant = Instant.now();
            for (int i = 0; i < noOfIteation; i++) {
                final var lines = sparkContext.textFile(testFilePath);
                final var pairRDD = lines.mapToPair(line -> new Tuple2<>(line.length(), line));

                assertEquals(lines.count(), pairRDD.count());

                final var cachedPairedRdd = pairRDD.cache();
                final var counts = cachedPairedRdd.groupByKey();

                counts.take(10).forEach(tuple ->
                {
                    final Integer integer = tuple._1;
                    final int size = Iterables.size(tuple._2);
                });

                cachedPairedRdd.count();
            }
            final long timeElapsed = Instant.now().toEpochMilli() - instant.toEpochMilli();// noOfIteration
            System.out.println("------------------------------------------------------------");
            System.out.println("[GroupByKey Cached] Time elapsed: " + timeElapsed + " ms");
        }
    }

    @ParameterizedTest
    @MethodSource("getStorageLevel")
    @DisplayName("Test groupByKey() action any Persist(StorageLevel)")
    void testGroupByKeyWithPersistMemory(final StorageLevel storageLevel, final String LevelStr) {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final Instant instant = Instant.now();
            for (int i = 0; i < noOfIteation; i++) {
                final var lines = sparkContext.textFile(testFilePath);
                final var pairRDD = lines.mapToPair(line -> new Tuple2<>(line.length(), line));

                assertEquals(lines.count(), pairRDD.count());

                final var persistedPairedRdd = pairRDD.persist(storageLevel);
                final var counts = persistedPairedRdd.groupByKey();

                counts.take(10).forEach(tuple ->
                {
                    final Integer integer = tuple._1;
                    final int size = Iterables.size(tuple._2);
                });

                persistedPairedRdd.count();
            }
            final long timeElapsed = Instant.now().toEpochMilli() - instant.toEpochMilli();// noOfIteration
            System.out.println("------------------------------------------------------------");
            System.out.println("[GroupByKey Cached] Time elapsed: " + timeElapsed + " ms "+ LevelStr);
        }

    }


    private static Stream<Arguments> getStorageLevel() {
        return Stream.of(
                Arguments.of(StorageLevel.MEMORY_ONLY(),"MEMORY_ONLY"),
                Arguments.of(StorageLevel.MEMORY_AND_DISK(),"MEMORY_AND_DISK"),
                Arguments.of(StorageLevel.MEMORY_ONLY_SER(),"MEMORY_ONLY_SER"),
                Arguments.of(StorageLevel.MEMORY_AND_DISK_SER(),"MEMORY_AND_DISK_SER"),
                Arguments.of(StorageLevel.DISK_ONLY(),"DISK_ONLY"),
                Arguments.of(StorageLevel.OFF_HEAP(),"OFF_HEAP"),
                Arguments.of(StorageLevel.NONE(),"NONE"),
                Arguments.of(StorageLevel.MEMORY_ONLY_2(),"MEMORY_ONLY_2"),
                Arguments.of(StorageLevel.MEMORY_AND_DISK_2(),"MEMORY_AND_DISK_2"),
                Arguments.of(StorageLevel.MEMORY_ONLY_SER_2(),"MEMORY_ONLY_SER_2"),
                Arguments.of(StorageLevel.DISK_ONLY_2(),"DISK_ONLY_2"),
                Arguments.of(StorageLevel.DISK_ONLY_3(),"DISK_ONLY_3"));
    }
}