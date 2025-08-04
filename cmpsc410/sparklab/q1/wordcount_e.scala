//mandatory imports for spark rdds
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.SparkContext._
import org.apache.spark.rdd.RDD

object Q1 {
    //the help function of spark rdd
    def main(args: Array[String]) = {
      val sc = getSC()  
      val myrdd = getRDD(sc)
      val counts = doWordCount(myrdd)
      saveit("spark1output", counts)
    }
    def getSC() = {
      val conf = new SparkConf().setAppName("wc_e")
      val sc = new SparkContext(conf)
      sc
    }
    def getRDD(sc:SparkContext) = {
      sc.textFile("/datasets/wap")
    }
    def saveit(name: String, counts: org.apache.spark.rdd.RDD[(String, Long)]) = {
    counts.saveAsTextFile(name)
    }

    def doWordCount(input: RDD[String])= {
      val words = input.flatMap(_.split("\\W+")) //split by whitespace
      //give a list of the words in this line
      val noblank = words.filter(x => x.size > 0)
      //filt out the whitespace that might count to words
      val have_e = noblank.filter(x=>x.contains("e"))
      //filt out the words that not contain e letter in the word string
      val kv = have_e.map(word => (word,1L))
      //count the word to key and count one times for sumup
      val counts = kv.reduceByKey((x,y) => x+y)
      //sum up
      counts //output
    }
    def getTestRDD(sc: SparkContext): RDD[String] = {
      val mylines = List(" a  bbb \t  bbb cc   ddd",
                        "cc bbb ddd",
                        "ee ee")
     sc.parallelize(mylines, 3)
    }

    def expectedOutput(sc: SparkContext): RDD[(String, Int)] = {
      val expectedanslist =List(("ee",2))
      sc.parallelize(expectedanslist, 1)
    }

}
