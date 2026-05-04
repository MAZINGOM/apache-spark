package shanduCorp.charpter07_mapping;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;


import static org.junit.jupiter.api.Assertions.assertTrue;

public class RDDFilterTest {

    @Test
    @DisplayName("Test filter() mehtod in Spark RDD")
    void testFilterInSparkRDD() {
        final SparkConf sparkConf = new SparkConf().setAppName("RDDFlatMapTest").setMaster("local[*]");
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {

            final String textFilePath = Path.of("src", "test", "resources", "magna-carta.txt.gz").toString();
            final var lines = sparkContext.textFile(textFilePath);


            final JavaRDD<String> words = lines.flatMap(line -> List.of(line.split("\\s")).iterator());
            System.out.println("Total no of words in file: " + words.count());


            final var filteredWords = words.filter(word -> (word != null) && (word.trim().length() > 0));
            System.out.println("Total no of words after filtering : " + filteredWords.count());
            assertTrue(filteredWords.count() < words.count());


            System.out.println("First few words: ");
            filteredWords.take(10).forEach(System.out::println);

        }
    }

}
