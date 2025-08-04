//mandatory imports for spark rdds
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.SparkContext._
import org.apache.spark.rdd.RDD

object Q2 {
    //the help function of spark rdd
    def main(args: Array[String]) = {
      val sc = getSC()  
      val myrdd = getRDD(sc)
      val counts = doWordCount(myrdd)
      saveit("spark2output", counts)
    }
    def getSC() = {
      val conf = new SparkConf().setAppName("wc_2e")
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
      //sum up the all word count
      val no_less_than_2 = counts.filter{case((word,times)) => times >= 2}
      // if times less than 2 we filt it out.
      no_less_than_2
      // output
    }
    def getTestRDD(sc: SparkContext): RDD[String] = {
      val testlist = List(" The life is hard!","But life need goes on.","Save your power for your target,","Keep push on!")
      sc.parallelize(testlist,4)
    }
    def expectedOutput(sc: SparkContext): RDD[(String, Int)] = {
      val expectedanslist =List(("life",2))
      sc.parallelize(expectedanslist,1)
    }


}
