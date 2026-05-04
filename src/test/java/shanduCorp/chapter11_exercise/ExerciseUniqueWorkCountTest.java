package shanduCorp.chapter11_exercise;

import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import scala.Tuple2;

import java.nio.file.Path;
import java.util.List;


public class ExerciseUniqueWorkCountTest {

    private final SparkConf sparkConf = new SparkConf().setAppName("ExerciseUniqueWorkCountTest")
            .setMaster("local[*]");


    @Test
    @DisplayName("Excercise 1 - Unique word Count from a file")
    void excercise1() {
        try (final var sparkContext = new JavaSparkContext(sparkConf)) {
            final String testFilePath = Path.of("src", "test", "resources", "magna-carta.txt.gz").toString();

          //  final var myRdd = sparkContext.textFile(testFilePath);

            final JavaRDD<String> filterwords = sparkContext.textFile(testFilePath).map(line -> line.replaceAll("[^a-zA-Z\\s]", "")
                            .toLowerCase()).flatMap(line -> List.of(line.split("\\s")).iterator())
                    .filter(word -> (word != null && word.trim().length() > 0));


            final JavaPairRDD<String, Long> counts = filterwords.mapToPair(word -> new Tuple2<>(word, 1L)).reduceByKey(Long::sum);

            counts.take(10).forEach(System.out::println);

            System.out.println("------------------------------");


            //Bonus Task: Find the top 10 words with maximum counts
            System.out.println("Top 10 words with maximum counts: ");

            counts.mapToPair(tuple -> new Tuple2<>(tuple._2, tuple._1))
                    .sortByKey(false)
                    .take(10).forEach(tuple -> System.out.println(" " + tuple._2 +" "+ tuple._1));

        }
    }
}
