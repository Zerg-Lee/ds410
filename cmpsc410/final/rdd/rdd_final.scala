import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.SparkContext._

object RDDFinal {  

    def main(args: Array[String]) = {  // autograder will call this function
        //remember, RDDs only
        val sc = getSC()  // one function to get the sc variable
        val myrdd = getRDD(sc) // on function to get the rdd
        val answer = doFinal(myrdd) // additional functions to do the computation
        saveit(answer, "rdd_final")  // save the rdd to your home directory in HDFS
    }

    def getSC(): SparkContext = {
        val conf = new SparkConf().setAppName("rddfinal")//change this
        val sc = SparkContext.getOrCreate(conf)
        sc
    }

    def getRDD(sc:SparkContext): RDD[String] = { // get the big data rdd
        sc.textFile("/datasets/facebook")
    }

    def doFinal(input: RDD[String]): RDD[(String, (Int, Int))] = {
        val the_datas = input.map(_.split("\\W+") match{case Array(left,right) => (left,right)})
        val the_left = the_datas.map{case((left,right)) => (left,1)}
        val the_right = the_datas.map{case((left,right)) => (right,1)}
        val left_counts = the_left.reduceByKey((x,y) => x+y)
        val right_counts = the_right.reduceByKey((x,y) => x+y)
        val the_list = left_counts.join(right_counts)
        val no_less_than_three = the_list.filter{case((key,(leftnum,rightnum))) => (leftnum+rightnum >= 3) }
        no_less_than_three
    }
   
    def getTestRDD(sc: SparkContext): RDD[String] = {
       val testlist = List("1 1","2 2","3 3","4 5","2 3")
       sc.parallelize(testlist,5)
    }

    def expectedOutput(sc: SparkContext): RDD[(String, (Int, Int))] = {
       val expectedanslist = List(("2",(2,1)),("3",(1,2)))
       sc.parallelize(expectedanslist,2)
    }

    def saveit(myrdd: RDD[(String, (Int, Int))], name: String) = {
        myrdd.saveAsTextFile(name)
    }

}

