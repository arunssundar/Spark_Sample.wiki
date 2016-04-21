

import org.apache.spark.{SparkContext, SparkConf}
import org.apache.spark.SparkContext._
import org.apache.spark.Partitioner
import org.apache.spark.HashPartitioner
import org.apache.hadoop.io._

object YulesQ {

def main(args: Array[String]) 
{

if (args.length < 9) {
      System.err.println("Usage: YulesQ - <cdt_yule_prime_pair_lateral> <cdt_yuleq_exposed_hh> <cdt_yule_hh_cross_array> <numpartition> <output_Hdfs_location> <Broadcastfactory> <Broadcast_Block_Size> <spark.storage.memoryFraction> <spark.shuffle.memoryFraction> ")
      System.exit(1)
    }

val sparkConf = new SparkConf()
                .setAppName("YulesQ Generation")
                .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .set("spark.broadcast.factory", s"org.apache.spark.broadcast.${args(5)}BroadcastFactory")
                .set("spark.broadcast.blockSize", args(6))
                .set("spark.storage.memoryFraction", args(7))
                .set("spark.shuffle.memoryFraction",args(8))

val sc = new SparkContext(sparkConf)


// args(0) corresponds to the HDFS files pertaining to cdt_yule_prime_pair_lateral Hive table. 
// This table contains the possible item combinations submitted part of the project

val rollup_id            = sc.sequenceFile[BytesWritable,String](args(0))
val rollup_id_cnt        = rollup_id.count()
val rollup_id_arr        = rollup_id.map(x => x._2.split('\01')).map (x => x(0) + "_" + x(1)).collect().sortWith(_ < _)

// args(1) corresponds to the HDFS files pertaining to cdt_yuleq_exposed_hh Hive table. 
// This table contains the item list exposed to the HouseHolds

val rollup_id_exp = sc.sequenceFile[BytesWritable,String](args(1))
val rollup_id_exp_rdd = rollup_id_exp.map(x => x._2.split('\01')).map(x =>  ((x(0).toInt, x(1).toLong),2)).partitionBy(new HashPartitioner(args(3).toInt))

// args(2) corresponds to the HDFS files pertaining to cdt_yule_hh_cross_array Hive table. 
// This table contains the item list purchased by the HouseHolds

val rollup_id_pur = sc.sequenceFile[BytesWritable,String](args(2))
val rollup_id_pur_rdd = rollup_id_pur.map(x => x._2.split('\01')).map(x => (x(0).toInt, x(1).split('\02').toList)).flatMap { case(x,y) => y.map{ z => ((x, z.toLong),1) }}.partitionBy(new HashPartitioner(args(3).toInt))
                                    
val rollup_join =  rollup_id_exp_rdd.cogroup(rollup_id_pur_rdd)
val rollup_transform = rollup_join.map(x => 
{
val     hh_id = x._1._1
val rollup_id = x._1._2

var purch_ind = false
var exp_ind = false

for (x1 <- x._2._1)
    exp_ind = true  
for (x1 <- x._2._2)
    purch_ind = true
   
val exp_purch_ind : Short = if (purch_ind == true)  1 else 2

val rollup_concat = (rollup_id, exp_purch_ind)

(hh_id,rollup_concat)
}
)

val rollup_group = rollup_transform.groupByKey()

// Consolidates the House Hold Count for Households having same item purchase and exposure patterns

val rollup_group_transform = rollup_group.map(x => (x._2.toList.sortWith(_._1 > _._1) , 1))

val rollup_group_reduce = rollup_group_transform.reduceByKey((x,y) => (x + y))
                                                .map(x => (x._1.toArray, x._2))
                                                
// Broadcast the array with the different possible item combination

val brcast_rollup_id = sc.broadcast(rollup_id_arr)
val brcast_rollup_id_cnt = sc.broadcast(rollup_id_cnt)

// Below steps iterates the Household purchase and expose patterns and derives the 
// A_B, A_NOTB, B_NOTA, NOTA_NOTB counts for the possible item combinations

val temp = rollup_group_reduce.mapPartitions { (iter) => 

var a_b_arr            = new Array[Long] (brcast_rollup_id_cnt.value.toInt)
var a_notb_arr         = new Array[Long] (brcast_rollup_id_cnt.value.toInt)
var b_nota_arr         = new Array[Long] (brcast_rollup_id_cnt.value.toInt)
var nota_notb_arr      = new Array[Long] (brcast_rollup_id_cnt.value.toInt)

var rollup_pair_length : Int = brcast_rollup_id_cnt.value.toInt - 1

for (row <- iter)
{

var hh_cnt     = row._2
var row_length = row._1.length - 1
var rollup1_id : Long = 0
var rollup2_id : Long = 0
var rollup1_ind : Short = 0
var rollup2_ind : Short = 0 
var a_b       : Long = 0
var a_notb    : Long = 0
var b_nota    : Long = 0
var nota_notb : Long = 0
var temp_swap : Long = 0
var x1 = " "
var iter_iplusone = 0
var iter_i : Int = 0
var iter_j : Int = 0
var iter_k : Int = 0

for (iter_i <- 0 to row_length)
  {

   rollup1_id  = row._1(iter_i)._1
   rollup1_ind = row._1(iter_i)._2
   iter_iplusone = iter_i + 1

   for (iter_j <-  iter_iplusone to row_length)
     {
         rollup2_id  = row._1(iter_j)._1
         rollup2_ind = row._1(iter_j)._2
         
         a_b        = 0
         a_notb     = 0
         b_nota     = 0
         nota_notb  = 0

         if (rollup1_ind == 1 && rollup2_ind == 1)
             a_b = hh_cnt
         if (rollup1_ind == 1 && rollup2_ind == 2)
             a_notb = hh_cnt
         if (rollup1_ind == 2 && rollup2_ind == 1)
             b_nota = hh_cnt
         if (rollup1_ind == 2 && rollup2_ind == 2)
             nota_notb = hh_cnt

         if (rollup1_id > rollup2_id)
              x1 = (rollup1_id + "_" + rollup2_id)
         else
             { 
              x1 = (rollup2_id + "_" + rollup1_id)
              temp_swap = a_notb
              a_notb    = b_nota
              b_nota    = temp_swap  
             }

         
         // Perform Binary Search to find the index of the Array Element so that YulesQ AB counts could be aggregated 
         
         var left  : Int = 0
         var right : Int = rollup_pair_length
         var mid   : Int = 0
         var done_ind = false
         
         
         while ((left <= right) && (done_ind == false)) {
             mid = left + (right - left)/2
           if (brcast_rollup_id.value(mid) == x1)
              done_ind = true
              else if (brcast_rollup_id.value(mid) > x1)   
                 right = mid - 1
                 else 
                   left = mid + 1
         }
         
         if (done_ind == false) {
            System.err.println("YulesQ Error : Index not found for rollup_id pair :" + x1)
            System.exit(1)
    }
         
         a_b_arr(mid)       = a_b_arr(mid) + a_b
         a_notb_arr(mid)    = a_notb_arr(mid) + a_notb
         b_nota_arr(mid)    = b_nota_arr(mid) + b_nota
         nota_notb_arr(mid) = nota_notb_arr(mid) + nota_notb
     }
  }

}

(for (iter_k <- 0 to rollup_pair_length)
     yield (iter_k, (a_b_arr(iter_k), a_notb_arr(iter_k), b_nota_arr(iter_k), nota_notb_arr(iter_k)))
).iterator

}

val final_result = temp.reduceByKey{case ((x1, x2, x3, x4), (y1, y2, y3, y4)) => (x1 + y1, x2 + y2, x3 + y3, x4 + y4)}

// Below steps Generates the Q Measure and Odd Measure for the possible item combinations

val q_measure_final = final_result.map {x =>
  
var rollup_id_split_array = brcast_rollup_id.value(x._1).split("_")  

val rollup_id1  =  rollup_id_split_array(0).toLong
val rollup_id2  =  rollup_id_split_array(1).toLong

val a_b       : Long  =  x._2._1
val a_notb    : Long  =  x._2._2
val b_nota    : Long  =  x._2._3
val nota_notb : Long  =  x._2._4
var odds      : Double =  0
var q_measure : Double =  0

if ((a_notb * b_nota) == 0)
  odds  = 0 
else 
  odds =  (a_b * nota_notb).toDouble / (a_notb * b_nota).toDouble

if ( ((a_b * nota_notb) + (a_notb * b_nota)) == 0)
  q_measure  = 0 
else 
  q_measure  = ((a_b * nota_notb) - (a_notb * b_nota)).toDouble / ((a_b * nota_notb) + (a_notb * b_nota)).toDouble

(rollup_id1 + "," + rollup_id2 + "," + a_b + "," + a_notb + "," + b_nota + "," + nota_notb + "," + odds + "," + q_measure)

}
// args(4) corresponds to the output HDFS location
q_measure_final.saveAsTextFile(args(4))
}
}
