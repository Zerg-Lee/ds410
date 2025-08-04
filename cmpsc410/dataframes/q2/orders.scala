//add the imports
import org.apache.spark.sql.{Dataset, DataFrame, SparkSession, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.expressions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions.udf

object Q2 {

    def main(args: Array[String]) = {  // this is the entry point to our code
        // do not change this function
        val spark = getSparkSession()
        import spark.implicits._
        val (c, o, i) = getDF(spark)
        val counts = doOrders(c,o,i)
        saveit(counts, "dataframes_q2")  // save the rdd to your home directory in HDFS
    }


    def doOrders(customers: DataFrame, orders: DataFrame, items: DataFrame): DataFrame = {
        val customers_nonull_df= customers.na.fill(0L, Seq("CustomerID_customers"))
        val order_nonull_df= orders.na.fill(0L, Seq("CustomerID_orders"))
        val join_condition_data_customers_orders = customers_nonull_df.col("CustomerID_customers") === order_nonull_df.col("CustomerID_orders")
        val join_condition_data_items_orders = items.col("StockCode_items") === order_nonull_df.col("StockCode_orders")
        val joining_df = order_nonull_df.join(customers_nonull_df, join_condition_data_customers_orders)
        val joined_df = joining_df.join(items, join_condition_data_items_orders)
        val df = joined_df.selectExpr("Country","Quantity * UnitPrice as total_cost")
        val grouped = df.groupBy("Country")
        val aggregated = grouped.agg(sum("total_cost"))
        aggregated
    }

    def getDF(spark: SparkSession): (DataFrame, DataFrame, DataFrame) = {

        val customersSchema =new StructType().add("CustomerID_customers",LongType,true).add("Country",StringType,true)
        val itemsSchema =new StructType().add("StockCode_items",StringType,true).add("Description",StringType,true).add("UnitPrice",DoubleType,true)
        val orderSchema =new StructType().add("InvoiceNo",LongType,true).add("StockCode_orders",StringType,true).add("Quantity",LongType,true).add("InvoiceDate",StringType,true).add("CustomerID_orders",LongType,true)
        
        val data_customers ="/datasets/orders/customers.csv"
        val data_items ="/datasets/orders/items.csv"
        val data_order0 ="/datasets/orders/orders-00000"
        val data_order1 ="/datasets/orders/orders-00001"
        val data_order2 ="/datasets/orders/orders-00002"
        val data_order3 ="/datasets/orders/orders-00003"
        val data_order4 ="/datasets/orders/orders-00004"
        val data_order5 ="/datasets/orders/orders-00005"
        val data_order6 ="/datasets/orders/orders-00006"
        val data_order7 ="/datasets/orders/orders-00007"
        
        val df_customers = spark.read.format("csv").schema(customersSchema).option("header","true").option("delimiter","\t").load(data_customers)
        
        val df_items = spark.read.format("csv").schema(itemsSchema).option("header","true").option("delimiter","\t").load(data_items)
        
        val df_order = spark.read.format("csv").schema(orderSchema).option("header","true").option("delimiter","\t").load(data_order0,data_order1,data_order2,data_order3,data_order4,data_order5,data_order6,data_order7)
        
        (df_customers,df_order,df_items)
    }

    def getSparkSession(): SparkSession = {
        val spark = SparkSession.builder().getOrCreate()
        spark
    }

    def getTestDF(spark: SparkSession): (DataFrame, DataFrame, DataFrame) = {
        // don't forget the spark.implicits
        import spark.implicits._
        // return 3 dfs (customers, orders, items)
        val course1 = Seq(("DS 410", "Westgate"),("CMPSC 448", "Leonhard"),("CMPSC 431","Westgate")).toDF("name", "building")
        val course2 = Seq(("DS 410", "Westgate"),("CMPSC 448", "Leonhard"),("CMPSC 431","Westgate")).toDF("name", "building")
        val course3 = Seq(("DS 410", "Westgate"),("CMPSC 448", "Leonhard"),("CMPSC 431","Westgate")).toDF("name", "building")
        (course1,course2,course3)
    }
    def expectedOutput(spark: SparkSession) = {
        import spark.implicits._
        val fake = 0
        fake
    }

    def saveit(counts: DataFrame, name: String) = {
      counts.write.format("csv").mode("overwrite").save(name)

    }

}

