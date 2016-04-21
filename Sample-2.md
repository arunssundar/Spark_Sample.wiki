
import org.apache.spark.{ SparkContext, SparkConf }
import org.apache.spark.SparkContext._
import org.apache.hadoop.io.BytesWritable

object SalesMetricsItemDescriptionRankLogic {

  /*
   *  args(0) : HDFS location of cust_scan_store_wkly_agg table
   *  args(1) : HDFS location of Item_dim table
   *  args(3) : HDFS output location of the Rank logic code
   */
def main(args: Array[String]): Rank = {

    // The below 3 lines needs to be uncommented and the hard coded path variables commented with the object is run
    //val custScanStoreWklyAggLocation = args(0)
    //val itemDimLocation = args(1)
    //val rankLogicOutputLocation = args(2)
    val custScanStoreWklyAggLocation = "/user/hive/warehouse/ao_bdl_aggr.db/cust_scan_store_wkly_agg"
    val itemDimLocation = "/user/hive/warehouse/common_transaction_model.db/item_dim"
    val rankLogicOutputLocation = "hdfs://Dev6HA/user/hive/warehouse/ecs_adhoc.db/ProductUniverseoutput"
    val salesWklyAggregated  = sc.sequenceFile[BytesWritable,String](custScanStoreWklyAggLocation+"/*")
    val salesWklyAggregated_rdd = salesWklyAggregated.map(x => x._2.split('\01'))

    // This Line needs to be removed once the processed sales metrics file location is provided
    val salesWklyAggregated_DeptFilter=salesWklyAggregated_rdd.filter( line => line(1).equals("133") && line(3).toInt >= 201503 &&
    line(3).toInt <= 201507 )
    val itemDim  = sc.textFile(itemDimLocation+"/*")
    val itemDimTotal = itemDim.map(x => x.split('\u0001'))

   // This filters in the below line of code needs to be removed once the processed Item attributes file location is provided
    val itemDimFiltered=itemDimTotal.map(x => (x(6) , x(97) , x(8) , x(52) , x(1) , x(10), x(11) , x(27))).filter( x=>
      x._5.equals("Y") && x._6.equals("1") && x._7.equals("US") && x._8.equals("133"))

    val itemDimJoinSetAggregated=itemDimFiltered.map(scanItem => (scanItem._1.toInt,scanItem))
    val mappedSalesWklyAggregated = salesWklyAggregated_DeptFilter.map(scanRecord => (scanRecord(5).toInt, scanRecord))
    //Joining the sales metrics and Item attributes RDD to get a combined RDD to be processed.
    val ScanItemDimJoinSet=mappedSalesWklyAggregated.join(itemDimJoinSetAggregated)
    val ScanItemDimFlatData=ScanItemDimJoinSet.map(x => (x._1,x._2._1(0),x._2._1(1),x._2._1(2),x._2._1(3),x._2._1(4)
    ,x._2._1(5),x._2._1(6),x._2._1(7),x._2._1(8),x._2._1(9),x._2._1(10),x._2._1(11)
    ,x._2._2._1,x._2._2._2,x._2._2._3,x._2._2._4,x._2._2._5,x._2._2._6,x._2._2._7) -> x._2._2._8.toFloat)

    //Summing the sales price by PrimeItemXRefNbr and ItemNbr
    val ScanItemRankLogicGroupBy=ScanItemDimFlatData.map(x => ((x._1._14.toLong,x._1._13.toLong,x._1._15,x._1._16),x._2)).
    reduceByKey((x:Float, y:Float) => x+y)
    //Sorting the PrimeItemXRefNbr and ItemNbr by total sales
    val ScanItemRankLogicGroupBySortedByKey = ScanItemRankLogicGroupBy.
    map(t => ((t._1._1.toLong,t._2.toFloat),(t._1._2.toString,t._1._3,t._1._4))).sortByKey(false)
    var previousPrimeNbr =0L
    var realCount=0
    var success =0
    var tempPrimeItemScanItemDescriptionValues=""
    var ScanItemFinalUniqueList = List("0,0,0,0")
    //Iterating on each set of sorted records of Prime item xref nbr's to implement the Rank Logic
    ScanItemRankLogicGroupBySortedByKey.collect.foreach(a => {

     /*
      *  Check if the current record's PrimeItemXRef number is same as present in previous
      * iteration(Iterating within a group of item_nbrs of the same PrimeItemXRef Nbr).
      */

     //Second condition is to take care of initial state
        if(previousPrimeNbr == a._1._1 || previousPrimeNbr == 0)
           {
     // This condition is to make sure only top five itemnbr's in each previous PrimeItemXRefNbr's group is selected
              if(realCount < 5){

     /*
      * This condition is to reset the value of this variable back to 1 from -1 to handle the below scenario:
      * PrimeItemXRefNbr has a top sales itemnbr with empty or null descriptions and has more records to be analyzed
      */
                  if(realCount == -1){
                   realCount=1
                 }
                 realCount=realCount+1
                 previousPrimeNbr=a._1._1
     // To make sure if the 2 description columns are not null or empty
                 if((a._2._2.isEmpty == false && a._2._2.trim.nonEmpty == true) && (a._2._3.isEmpty == false && a._2._3.trim.nonEmpty == true)){
                  if(success == 0){
     //The iteration when we have a successful top sold ItemNbr with non empty/non null descriptions we output the pair
                     success = 1
     //Adding the record to the List with the required description values
                     ScanItemFinalUniqueList=ScanItemFinalUniqueList:+ a._1._1.toString+","+a._2._1.toString+","+a._2._2+","+a._2._3
                   }
                }
             }
           }
           //If the current PrimeItemXRefNbr is a new one as a group
         else{

            /*
             * If there are multiple itemNbr's for a single PrimeItemXRefNbr and all have description values and null or empty
             * Then when we come to know that the PrimeItemXRefNbr has changed to a new one(check-point), check if any record
             * for this pair is sent to output and see if the number of records for this pair is more than 1(for only one pair, it
             * is handled below)
             * Here the PrimeItemXRefNbr and itemNbr pair is selected of the one which is having
             * maximum sales(instead of latest/last pair).(Subject to change of business requirement as this wasnt clear at the
             * time of implementation)
             */

             if(success == 0 && realCount > 1){
               ScanItemFinalUniqueList=ScanItemFinalUniqueList:+tempPrimeItemScanItemDescriptionValues
             }

            /*
             * Success variable is made zero whenever a new group of PrimeItemXRefNbr and itemNbr is started
             * And it is made as 1 when we get a successful pair.
             */

             success = 0

            /*
             * If there is one single PrimeItemXRefNbr and itemNbr combination with sales amount with empty/Null description values
             * Then the below condition checks the same and adds the previous records with the above state to the output with NA values
             */

             if(realCount == -1 && (previousPrimeNbr != a._1._1)){
                   ScanItemFinalUniqueList=ScanItemFinalUniqueList:+tempPrimeItemScanItemDescriptionValues
                   realCount = 1
             }

            /*
             * If the top sold ItemNbr within a PrimeItemXRefNbr group has non null /non empty description columns then
             * output the Pair output
             */

             if((a._2._2.isEmpty == false && a._2._2.trim.nonEmpty == true) && (a._2._3.isEmpty == false && a._2._3.trim.nonEmpty == true)){
                  if(success == 0){
                     success = 1
                     realCount = 1
                     ScanItemFinalUniqueList=ScanItemFinalUniqueList:+ a._1._1.toString+","+a._2._1.toString+","+a._2._2+","+a._2._3
                  }
               }
           // If the top/first pair of PrimeItemXRefNbr and itemNbr has empty/ null description values.
               else{
                    realCount = -1
                    tempPrimeItemScanItemDescriptionValues = a._1._1.toString+","+a._2._1.toString+",NA,NA"
               }
               previousPrimeNbr = a._1._1
          }
        })
     //Create an RDD of the List created for further processing
     val ScanItemFinalUniqueListRdd = sc.parallelize(ScanItemFinalUniqueList)

     /*
      * Data Prep for joining the 2 data sets.
      * First one with set of PrimeItemXRef and item_nbr, description values and
      * Second data set having the transaction information for which the description values needs to be added based on specific
      * PrimeItemXRef and ItemNbr join conditions.
      */

     val ScanItemRequiredItemsListPrep = ScanItemFinalUniqueListRdd.map( x=> x.split(",")).map( fields =>
       (fields(0).toLong,( fields(1).toLong,fields(2),fields(3) ) ) )
     val ScanItemMasterListPrep = ScanItemDimFlatData.map(x => (x._1._14.toLong,(x._1._2,x._1._3,x._1._4,x._1._5,
       x._1._6,x._1._7,x._1._8,x._1._9,x._1._10,x._1._11,x._1._12,x._1._13,x._1._14,x._1._15,x._1._16,x._1._17,x._1._18,
       x._1._19,x._1._20,x._2)))

    /*
     * Joining the 2 data sets to be joined on 2 columns for more accuracy.
     * Even though an ItemNbr occurs within only one PrimeItemXRef number group, both conditions are applied to make it more precise.
     */

     val ScanItemRequiredItemsListJoin=ScanItemMasterListPrep.join(ScanItemRequiredItemsListPrep)
     val ScanItemDimFlatData=ScanItemRequiredItemsListJoin.map(x => x._2._1._1 + "," + x._2._1._2 + "," + x._2._1._3
        + "," + x._2._1._4 + "," + x._2._1._5 + "," + x._2._1._7 + "," + x._2._1._8 + "," + x._2._1._9 + "," +
        x._2._1._10 + "," + x._2._1._11 + "," + x._2._1._12 + "," + x._2._1._13 + "," + x._2._1._14 + "," +
        x._2._1._15 + "," + x._2._1._16 + "," + x._2._1._17 + "," + x._2._1._18 + "," + x._2._1._19 + "," +
        x._2._1._20 + "," + x._2._2._2 + "," + x._2._2._3)

    // Saving the contents of the RDD to the output location
    ScanItemDimFlatData.saveAsTextFile(rankLogicOutputLocation)
}
}
