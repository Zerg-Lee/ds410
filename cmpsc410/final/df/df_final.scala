import org.apache.spark.sql.{Dataset, DataFrame, SparkSession, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.expressions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.udf

object DFFinal {  

    def main(args: Array[String]) = {  // autograder will call this function
        //remember, DataFrames only
        val spark = getSparkSession()
        import spark.implicits._
        val mydf = getDF(spark)
        val answer = doFinal(mydf)
        saveit(answer, "df_final")

    }

    def doFinal(input: DataFrame): DataFrame = {
        val left = input.selectExpr("left as num","1 as leftnum","0 as rightnum")
        val right = input.selectExpr("right as num","0 as leftnum","1 as rightnum")
        val alllist = left.union(right)
        val gourped = alllist.groupBy("num")
        val aggregated = grouped.agg(sum("leftnum"),sum("rightnum"))
        aggregated
    }

    def getSparkSession(): SparkSession = {
        val spark = SparkSession.builder().getOrCreate()
        spark
    }

    def getDF(spark: SparkSession): DataFrame = {
        val mySchema =new StructType().add("left",StringType,true).add("right",StringType,true)
        val data_fb ="/datasets/facebook"
        val df_fb = spark.read.format("csv").schema(mySchema).option("header","false").option("delimiter","\\W+").load(data_fb)
        df_fb
    }
    
    def getTestDF(spark: SparkSession): DataFrame = {
        import spark.implicits._

    }

    def expectedOutput(spark: SparkSession): DataFrame = {
        import spark.implicits._

    }
 
    def saveit(counts: DataFrame, name: String) = {
      counts.write.format("csv").mode("overwrite").save(name)

    }

}


