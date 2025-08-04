import org.apache.spark.sql.{Dataset, DataFrame, SparkSession, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.expressions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.udf

object Q1 {

    def main(args: Array[String]) = {  // this is the entry point to our code
        // do not change this function
        val spark = getSparkSession()
        import spark.implicits._
        val mydf = getDF(spark) 
        val counts = doCity(mydf) 
        saveit(counts, "dataframes_q1")  // save the rdd to your home directory in HDFS
    }

    def registerZipCounter(spark: SparkSession) = {
        val zipCounter = udf({x: String => Option(x) match {case Some(y) => y.split(" ").size; case None => 0}})
        spark.udf.register("zipCounter", zipCounter) // registers udf with the spark session
    }

    def doCity(input: DataFrame): DataFrame = {
      val df = input.selectExpr("stateAbbreviation","city","population","zipCounter(zipCode) as ZipCountNum")
      val df_no_null = df.where(col("population").isNotNull)
      val grouped = df_no_null.groupBy("stateAbbreviation")
      val aggregated = grouped.agg(count("city").as("numberOfCitis"),sum("population").as("statePopulation"),max("ZipCountNum"))
      aggregated
    }

    def getDF(spark: SparkSession): DataFrame = {
        // when spark reads dataframes from csv, when it encounters errors it just creates lines with nulls in 
        // some of the fields, so you will have to check the slides and the df to see where the nulls are and
        // what to do about them
        val mySchema =new StructType().add("city",StringType,true).add("stateAbbreviation",StringType,true).add("state",StringType,true).add("county",StringType,true).add("population",LongType,true).add("zipCode",StringType,true).add("ID",LongType,true)
        val data_city ="/datasets/cities/cities.csv"
        val df_city = spark.read.format("csv").schema(mySchema).option("header","false").option("delimiter","\t").load(data_city)
        df_city
    }

    def getSparkSession(): SparkSession = {
        val spark = SparkSession.builder().getOrCreate()
        registerZipCounter(spark) // tells the spark session about the UDF
        spark
    }

    def getTestDF(spark: SparkSession): DataFrame = {
        import spark.implicits._ //so you can use .toDF
        // check slides carefully. note that you don't need to add headers, unlike RDDs
        val mySchema =new StructType().add("city",StringType,true).add("stateAbbreviation",StringType,true).add("state",StringType,true).add("county",StringType,true).add("population",LongType,true).add("zipCode",StringType,true).add("ID",LongType,true)
        val data_city ="/datasets/cities/cities.csv" 
        val df_city = spark.read.format("csv").schema(mySchema).option("header","true").option("delimiter","\t").load(data_city)
        val df_city_no_null = df_city.na.drop()
        df_city_no_null
    }

    def expectedOutput(spark: SparkSession): DataFrame = {
        import spark.implicits._ //so you can use .toDF
        val mySchema =new StructType().add("city",StringType,true).add("stateAbbreviation",StringType,true).add("state",StringType,true).add("county",StringType,true).add("population",LongType,true).add("zipCode",StringType,true).add("ID",LongType,true)
        val data_city ="/datasets/cities/cities.csv"
        val df_city = spark.read.format("csv").schema(mySchema).option("header","true").option("delimiter","\t").load(data_city)
        val df_city_no_null = df_city.na.drop()
        df_city_no_null
    }

    def saveit(counts: DataFrame, name: String) = {
        counts.write.format("csv").mode("overwrite").save(name)

    }

}
