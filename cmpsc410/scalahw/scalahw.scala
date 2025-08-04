case class Neumaier(sum: Double, c: Double)
import scala.math._
object HW {

    // note it specifies the input (n) and its type (Int) along with the output
    // type List[Int] ( a list of integers)
    def q1(n: Int):List[Int] = {
      val the_answer_list = List.tabulate(n)(n=>(n+1)*(n+1))
       // returns something of the correct output type in order to compile
      the_answer_list
    }
    
    def q2(n: Int):Vector[Double] = {
      val the_answer_vec =  Vector.tabulate(n)(n=>sqrt(n+1))
      the_answer_vec
    }
    // In order to get the code to compile, you have to do the same with the rest of the
    // questions, and then fill in code to make them correct.

    def q3(x: Seq[Double]): Double = {
      val sum = x.foldLeft(0.0){(a:Double,b:Double) => a+b}
      sum
    }

    // you fill in the rest
   
    def q4(x: Seq[Double]): Double ={
      val sum = x.foldLeft(1.0){(a:Double,b:Double) => a*b}
      sum
    }

    def q5(x: Seq[Double]): Double ={
      val sum = x.foldLeft(0.0){(a:Double,b:Double)=>a+log(b)}
      sum
    }

    def q6(x: Seq[(Double, Double)]): (Double, Double) ={
      val doublesum = x.foldLeft((0.0,0.0))((a,b)=>(a._1+b._1,a._2+b._2))
      doublesum
    }

    def q7(x: Seq[(Double, Double)]): (Double, Double) ={
      val doublesum = x.foldLeft((0.0,-99.0))((a,b)=>(a._1+b._1,max(a._2,b._2)))
      doublesum
    }

    def q8(x: Int): (Int, Int) ={
      val list = for(i <- 1 to x) yield{(i,i)}
      val doublesum = list.foldLeft((0,1))((a,b)=>(a._1+b._1,a._2*b._2))
      doublesum
    }

    
    def q9(x:Seq[Int]): Int ={
      val odd = x.filter(x => x%2 == 0)
      val mapd = odd.map(x => x*x)
      val sum = mapd.foldLeft(0)((a,b)=>a+b)
      sum
    }


    def q10(x:Seq[Double]): Double ={
      val sum = x.foldLeft(0.0,1.0)((a,b)=>(a._1+b*a._2,a._2+1))
      sum._1
    }

    def q11(x:Seq[Double]):Double ={
      val sum = x.foldLeft(0.0,0.0){(a,b) =>
        val neumairar = new Neumaier(a._1,a._2) 
        val t = (neumairar.sum+b) 
        if(abs(neumairar.sum) >= abs(b)) { 
          (t,(neumairar.c + (neumairar.sum - t) +b))
        } 
        else{
          (t,(neumairar.c + ( b - t ) + neumairar.sum))
        } 
      }
      sum._1+sum._2
    }
}
