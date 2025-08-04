//mandatory imports for spark rdds
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.SparkContext._
import org.apache.spark.rdd.RDD

object Q4 {
    //the help function of spark rdd
    def main(args: Array[String]) = {
      val sc = getSC()  
      val myrdd = getRDD(sc)
      val counts = doRetail(myrdd)
      saveit("spark4output", counts)
    }
    def getSC() = {
      val conf = new SparkConf().setAppName("Retail2")
      val sc = new SparkContext(conf)
      sc
    }
    def getRDD(sc:SparkContext) = {
      sc.textFile("/datasets/retailtab")
    }
    def saveit(name: String, counts: org.apache.spark.rdd.RDD[(String, (Int, Double))])={
    counts.saveAsTextFile(name)
    }

//ALL FRONT IS AME AS THE EXAMPLE THAT GIVE US
    def doRetail(input: RDD[String]): RDD[(String, (Int, Double))] = {
      val invoice= input.map(_.split("\t") match{case Array(invoiceNo,stockCode,description,quantity,invoiceDate,unitPrice,customerID,country) => (invoiceNo,quantity,unitPrice)})
      //give the data that match the data type and choose the tuple (invoiceNo,quantity,unitPrice) pu int the RDD List
      val no_heading = invoice.filter(x => !(x == ("InvoiceNo","Quantity","UnitPrice")))
      // Filter that filt the header of each data col and leave the pure data
      val kv = no_heading.map{case((invoiceNo,quantity,unitPrice)) => (invoiceNo,(1,(quantity.toInt)*(unitPrice.toDouble)))}
      //give the lines number and total cost in this line, the out put like (invoiceNo,(1,tatal_cost))
      val sum_up = kv.reduceByKey{case((t_num_of_line,t_total_cost),(num_of_line,total_cost)) => (num_of_line + t_num_of_line,t_total_cost + total_cost)}
      // input (invoiceNo,(1,tatal_cost)) by fold the data up the output will be (invoiceNo,(sum_number_of_line,tatal_cost))
      sum_up
    }
    def getTestRDD(sc: SparkContext): RDD[String] = {
      val testlist = List("InvoiceNo  StockCode Description Quantity  InvoiceDate UnitPrice CustomerID  Country","536365  85123A  WHITE HANGING HEART T-LIGHT HOLDER  6 12/1/2010 8:26  2.55  17850 United Kingdom","536365 71053 WHITE METAL LANTERN 6 12/1/2010 8:26  3.39  17850 United Kingdom","536365 84406B  CREAM CUPID HEARTS COAT HANGER  8 12/1/2010 8:26  2.75  17850 United Kingdom","536365 84029G  KNITTED UNION FLAG HOT WATER BOTTLE 6 12/1/2010 8:26  3.39  17850 United Kingdom")
      sc.parallelize(testlist,5)
    }
    def expectedOutput(sc: SparkContext): RDD[(String, (Int, Double))] = {
      val expectedanslist =List(("536365",(4,77.98)))
      sc.parallelize(expectedanslist,1) 
    }


}
