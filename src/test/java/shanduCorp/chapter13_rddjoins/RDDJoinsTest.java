package shanduCorp.chapter13_rddjoins;

import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.junit.jupiter.api.*;
import scala.Tuple2;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public class RDDJoinsTest {

    public static final List<Tuple2<Integer, String>> customer = new ArrayList<>();
    public static final List<Tuple2<Integer, Double>> bills = new ArrayList<>();


    private JavaSparkContext sparkContext;
    private JavaPairRDD<Integer,String> customerPairs;
    private JavaPairRDD<Integer,Double> billsPairs;


    @BeforeAll
    static void beforeAll() {
        customer.add(new Tuple2<>(1, "John"));
        customer.add(new Tuple2<>(2, "Marry"));
        customer.add(new Tuple2<>(3, "Peter"));
        customer.add(new Tuple2<>(4, "Betty"));
        customer.add(new Tuple2<>(5, "David"));


        bills.add(new Tuple2<>(8, 150.50));
        bills.add(new Tuple2<>(2, 199.90));
        bills.add(new Tuple2<>(9, 2000.0));
        bills.add(new Tuple2<>(6, 3000.0));
        bills.add(new Tuple2<>(5, 4000.));
        bills.add(new Tuple2<>(10, 250.90));
        bills.add(new Tuple2<>(7, 123.90));

    }


    @BeforeEach
    void setUp() {
        final var sparkConf = new SparkConf().setAppName("RDDJoinsTest").setMaster("local[*]");
        sparkContext = new JavaSparkContext(sparkConf);

        customerPairs = sparkContext.parallelizePairs(customer);
        billsPairs = sparkContext.parallelizePairs(bills);
    }



    @AfterEach
    void tearDown() {
        sparkContext.close();
    }


    @Test
    @DisplayName("Test Inner Join in Spark RDD")
    void testInnerJoinInSparkRDD() {

        final  JavaPairRDD<Integer,Tuple2<String,Double>> innerJoinRdd = customerPairs.join(billsPairs);

        innerJoinRdd.collect().forEach(System.out::println);
        System.out.println("----------------------------------------------------------------------");

        innerJoinRdd.collect().forEach(j ->System.out.println( j._2._1 + " had order  of  "+
                " dollor " +
                j._2._2));
        System.out.println("----------------------------------------------------------------------");
    }


    @Test
    @DisplayName("Test left outer  Join in Spark RDD")
    void testleftOutterJoinInSparkRDD() {

        final var  leftOuterJoinRDD =
                customerPairs.leftOuterJoin(billsPairs);

        leftOuterJoinRDD.collect().forEach(System.out::println);
        System.out.println("----------------------------------------------------------------------");

        leftOuterJoinRDD.collect().forEach(
                j -> {
                    if(j._2._2.isPresent()) {
                        System.out.println( j._2._1 + " had order  of  "+
                                " dollor " +
                                j._2._2.get());
                    }else  {
                        System.out.println( j._2._1 + " has no  order");
                    }
                });
        System.out.println("----------------------------------------------------------------------");
    }

    @Test
    @DisplayName("Test right  outer  Join in Spark RDD")
    void testRightOutterJoinInSparkRDD() {

        final var  rightOuterJoinRDD =
                customerPairs.rightOuterJoin(billsPairs);

        rightOuterJoinRDD.collect().forEach(System.out::println);
        System.out.println("----------------------------------------------------------------------");

        rightOuterJoinRDD.collect().forEach(
                j -> {
                    if(j._2._1.isPresent()) {
                        System.out.println( j._2._1.get() + " had order  of  "+
                                " dollor " +
                                j._2._2);
                    }else  {
                        System.out.println( "DO NOT  KNOW  who  places the order of "+  j._2._2 );
                    }
                });
        System.out.println("----------------------------------------------------------------------");
    }

    @Test
    @DisplayName("Test full   outer  Join in Spark RDD")
    void testfullOutterJoinInSparkRDD() {

        final var  fullOuterRDD =
                customerPairs.fullOuterJoin(billsPairs);

        fullOuterRDD.collect().forEach(System.out::println);
        System.out.println("----------------------------------------------------------------------");

        fullOuterRDD.collect().forEach(
                j -> {
                    if(j._2._1.isPresent()) {
                        if (j._2._2.isPresent()) {
                            System.out.println( j._2._1.get() + " had order  of  "+
                                    " dollor " +
                                    j._2._2.get());
                        }else  {
                            System.out.println(" had NO  order " + j._2._1.get());
                        }

                    }else  {
                        if (j._2._2.isPresent()) {
                            System.out.println( "DO NOT  KNOW  who  places the order of "+  j._2._2 );
                        }else {
                            System.out.println("Unknown Record");// this will never be printed
                        }

                    }
                });
        System.out.println("----------------------------------------------------------------------");
    }


    @Test
    @DisplayName("Test Certesian Join in Spark RDD")
    void testCertesianJoinInSparkRDD() {

        final  JavaPairRDD<Tuple2<Integer,String>,Tuple2<Integer,Double>> cartesianJoin
                = customerPairs.cartesian(billsPairs);

        cartesianJoin.collect().forEach(System.out::println);
        System.out.println("----------------------------------------------------------------------");

    }



}
