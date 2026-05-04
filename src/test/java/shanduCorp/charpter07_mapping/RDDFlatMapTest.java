package shanduCorp.charpter07_mapping;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class RDDFlatMapTest {


    @Test
    @DisplayName("Test Flat() method in spark RDD")
    void testSparkReduceMethod() {
        final SparkConf sparkConf = new SparkConf().setAppName("RDDFlatMapTest").setMaster("local[*]");
        try (JavaSparkContext sparkContext = new JavaSparkContext(sparkConf)) {

            final String textFilePath = Path.of("src", "test", "resources", "magna-carta.txt.gz").toString();

            final var lines = sparkContext.textFile(textFilePath);

            System.out.println("Total lines in file : " + lines.count());

            JavaRDD<List<String>> mappedList = lines.map(line -> List.of(line.split("\\s")));

            System.out.println("Total mapped lines in file: " + mappedList.count());
            assertEquals(lines.count() ,mappedList.count());

            final JavaRDD<String> words = lines.flatMap(line -> List.of(line.split("\\s")).iterator());

            System.out.println("Total no of words in file: " + words.count());
            System.out.println("First few words: ");
            words.take(10).forEach(System.out::println);


        }
    }

}
