package shanduCorp.chapter5RDDexternalDataSetd;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.rdd.RDD;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.AccessDeniedException;
import java.nio.file.Path;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class RDDExtenalDataSets {
    private final SparkConf sparkConf = new SparkConf().setAppName("RDDExtenalDataSets").setMaster("local[*]");

    @ParameterizedTest
    @ValueSource(strings = {
            "/home/mazingo/data-engineering/JavaSpark/src/test/resources/1000words.txt",
            "/home/mazingo/data-engineering/JavaSpark/src/test/resources/wordslist.txt.gz"
           })
    @DisplayName("Test loading local text file into SPARK RDD")
    void testLoadingLocalTextFileIntoSparkRDD(final String localFilePath) {
        try(final var sparkContext= new JavaSparkContext(sparkConf)) {
             final  var myRdd = sparkContext.textFile(localFilePath);
            System.out.printf("Total lines in the file: %d%n",myRdd.count());
            System.out.println("Printing first 10 lines~>");

            myRdd.take(10).forEach(System.out::println);
            System.out.println("----------------\n");
        }
    }

    @ParameterizedTest
    @MethodSource("getFilePaths")
    @DisplayName("Test loading local text file into SPARK RDD Using Method Source " )
    void testLoadingLocalTextFileIntoSparkRDDUsingMethodSource(final String localFilePath) {
        try(final var sparkContext= new JavaSparkContext(sparkConf)) {
             final  var myRdd = sparkContext.textFile(localFilePath);

            System.out.printf("Total lines in the file: %d%n",myRdd.count());
            System.out.println("Printing first 10 lines~>");

            myRdd.take(10).forEach(System.out::println);
            System.out.println("----------------\n");
        }
    }

    @Test
    @DisplayName("Test loading whole directory file into Spark RDD ")
    void testLoadingWholeDirectoryFileIntoSparkRDD(){
        try(final var sparkContext= new JavaSparkContext(sparkConf)) {
            final  var  testDirPath = Path.of("src","test","resources").toString();
            final  var myRdd = sparkContext.wholeTextFiles(testDirPath);

            System.out.printf("Total files  in the Directory [%s] = %d%n",testDirPath,myRdd.count());
           /* System.out.println("Printing first 10 lines~>");

            myRdd.take(10).forEach(System.out::println);
            System.out.println("----------------\n");*/
            myRdd.collect().forEach(tuple -> {
                System.out.printf("File name: %s%n",tuple._1);
                System.out.println("-------------------");
                if (tuple._1.endsWith("properties")) {
                    System.out.printf("Contains of [%s]:%n",tuple._1);
                    System.out.println(tuple._2);
                }
            });
        }
    }


    @Test
    @DisplayName("Test loading csv file into Spark RDD ")
    void testLoadingCSVFileIntoSparkRDD(){
        try(final var sparkContext= new JavaSparkContext(sparkConf)) {
            final  var  testCSVFilePath = Path.of("src","test","resources","dma.csv").toString();
            final  var myRdd = sparkContext.textFile(testCSVFilePath);

            System.out.printf("Total number of lines   in csv file [%s] = %d%n",testCSVFilePath,myRdd.count());

            System.out.println("CSV Headers->");
            System.out.println(myRdd.first());
            System.out.println("-----------------");


            System.out.println("Printing first 10 lines->");
            myRdd.take(10).forEach(System.out::println);
            System.out.println("-----------------");

           final  var csvFields  = myRdd.map(line -> line.split(","));

           csvFields.take(5)
                   .forEach(fields -> System.out.println(String.join("|",fields)));


        }
    }


    @Test
    @DisplayName("Test loading Amazon S3 file into Spark RDD ")
    void testLoadingAamazonS3FileIntoSparkRDD(){
        try(final var sparkContext= new JavaSparkContext(sparkConf)) {
            // Replace Key with AWS account key (can find this on IAM)
            sparkContext.hadoopConfiguration().set("fs.s3a.access.key", "AWS access-key value");

            // Replace Key with AWS secret key (can find this on IAM)
            sparkContext.hadoopConfiguration().set("fs.s3a.secret.key", "AWS secret-key value");

            // Set the AWS S3 end point
            sparkContext.hadoopConfiguration().set("fs.s3a.endpoint", "s3.amazonaws.com");

            // Read a single text file
            final var myRdd = sparkContext.textFile("s3a://backstreetbrogrammer-bucket/1TrillionWords.txt.gz");

            assertThrows(AccessDeniedException.class,myRdd::count);


        }
    }

    private static Stream<Arguments> getFilePaths() {
        return  Stream.of(
                Arguments.of(Path.of("/home/mazingo/data-engineering/JavaSpark/src/test/resources/1000words.txt").toString(),
                        Path.of("home/mazingo/data-engineering/JavaSpark/src/test/resources/wordslist.txt.gz").toString())

        );
    }
}
