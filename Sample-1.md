/**
 * * Created By     : TCS
 * * Date           : 12-14-2015
 * * Application    : Gen_ProductUniv_Metrics.scala
 * * Workflow Name  : TBD
 * * Description    : Generates Product Universe Metrics File
 * * Change History :
 */

import org.apache.spark.{ SparkContext, SparkConf }
import org.apache.spark.SparkContext._
import org.apache.hadoop.io._
import org.apache.spark.storage.StorageLevel
import scala.collection.mutable.Map
import scala.collection.mutable.Set
import scala.collection.mutable.ListBuffer
import scala.math._
import java.net.InetAddress
import java.sql.Connection
import java.sql.DriverManager

object Gen_ProductUniv_Metrics {

  def main(args: Array[String]): Unit 
  = {

    val analysisJobId = args(0)
	
    val sparkConf = new SparkConf().setAppName("Product Universe Metrics Generation - " + analysisJobId)
                                   .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                                   .set("spark.broadcast.factory", s"org.apache.spark.broadcast.${args(1)}BroadcastFactory")
                                   .set("spark.broadcast.blockSize", args(2))
                                   .set("spark.storage.memoryFraction", args(3))
                                   .set("spark.shuffle.memoryFraction",args(4))
                                   //.setMaster("local")
    val sc = new SparkContext(sparkConf)

    val dbPropFile = sc.textFile(args(5))

    val dbProps = dbPropFile.map(x => x.split('=')).
                             map(x => (x(0), x(1))).collectAsMap

    val schemaName = args(6)

    val tableName = args(7)
 
    val parameterId = args(8)

    var connection: Connection = null

    val deptSelection = scala.collection.mutable.HashSet[String]()
    
    var dept = ""
    
    /*
     * Read the property file and toggle between Oracle DEV and PROD servers 
     * to fetch the Department-Category-SubCategory selection from the Oracle Table
     */
    try {
      val address = InetAddress.getLocalHost()

      val driver = dbProps.get("DATABASE_JDBC_DRIVER")

      val (url, user, password) =
        if ((address.getHostName().toLowerCase().startsWith("oser"))) {
          (
            dbProps.get("PROD_DATABASE_URL"),
            dbProps.get("PROD_DATABASE_USER"),
            dbProps.get("PROD_DATABASE_PASSWORD"))
        } else {
          (
            dbProps.get("DEV_DATABASE_URL"),
            dbProps.get("DEV_DATABASE_USER"),
            dbProps.get("DEV_DATABASE_PASSWORD"))
        }

      connection = DriverManager.getConnection(url match { case Some(y) => { y.toString() } case None => { "" } }, user match { case Some(y) => { y.toString() } case None => { "" } }, password match { case Some(y) => { y.toString() } case None => { "" } })

      val statement = connection.createStatement()

      val resultSet = statement.executeQuery("SELECT parameter_val FROM " + schemaName + "." + tableName + " WHERE analysis_job_id=" + analysisJobId + " and parameter_id in (" + parameterId + ")")
      while (resultSet.next()) {
        dept += resultSet.getString(1) + "~"
      }
      resultSet.close()
    } catch {
      case e: Exception =>
        e.printStackTrace()
    } finally {
      if (connection != null) {
        try {
          connection.close()
        } catch {
          case e2: Exception =>
            e2.printStackTrace()
        }
      }
    }

    /*
     * To parse the Department-Category-SubCategory selection criteria and 
     * skip the description part while retaining the respective Department, Category, SubCategory numbers delimited by "|"
     * Empty selection in Category or SubCategory will be accounted as "ALL"
     */

    var idx = 0
    var deptCatSubCatgList = ""
    val deptCatSubCatArray = dept.split("~")

    for (idx <- 0 to deptCatSubCatArray.size - 1) {

      var deptCatSubCat = deptCatSubCatArray(idx).split("-", 2)(0)

      if (deptCatSubCat.trim().isEmpty()) {
        deptCatSubCat = "ALL"
      }

      if (idx != 0 && idx % 3 == 0) {
        deptCatSubCatgList = deptCatSubCatgList.replaceFirst(".$", "")
        deptCatSubCatgList += ";" + deptCatSubCat.trim() + "|"
      } else {
        deptCatSubCatgList += deptCatSubCat.trim() + "|"
      }
    }

    val deptCatList = deptCatSubCatgList.replaceFirst(".$", "")
    
    /*
     * Custom start & end week, current date from oozie
     */

    val oozieProcessDateTime = args(9)
    
    val calendar_start_date= args(10)
    
    val customStartWmtWk = args(11)

    val customEndWmtWk = args(12)

    val processDate = oozieProcessDateTime.take(10)

    /*
     * Read calendar_date & wm_year_wk_nbr from calender_dim table starting 2012-01-01 to current date.
     * Retrieve all distinct wm_yr_wk_nbr and current wm_yr_wk_nbr
     */

    val calendarDim = sc.textFile(args(13))

    val calendarDimRDD = calendarDim.map(x => x.split('\01')).
                                     map(x => (x(1), x(46))).
                                     filter(x => x._1 >= calendar_start_date && x._1 <= processDate).
                                     persist(StorageLevel.MEMORY_ONLY)

    val customWmtWkSet = calendarDimRDD.filter(x => x._2.toInt >= customStartWmtWk.toInt && x._2.toInt <= customEndWmtWk.toInt).
                                  map(x => x._2).distinct.collect().toSet

    calendarDim.unpersist()

    /*
     * Dept, Catg, Subcatg nbrs from oozie
     */

    val deptNum = scala.collection.mutable.HashSet[String]()

    val deptCatSubCatRDD = deptCatList.split(';').
                                       map(x => x.split('|')).
                                       map(x => ((x(0), x(1), x(2))))

    for (dptCatSubItr <- deptCatSubCatRDD) {

      deptNum += dptCatSubItr._1
    }

    /*
     * To read the item_dim table with current_ind, base_div_nbr & buying_region_code filters and retrieve the item attributes 
     * into a RDD for the given departments
     */

    val itemDim = sc.textFile(args(14))

    val itemDimRDD = itemDim.map(x => x.split("\01")).
                             filter(x => x(11) == "US" && x(1) == "Y" && x(10) == "1" && x(66) == """\N""" && deptNum.exists(y => y == x(23))).
                             map(x => ((x(6)), (x(23), x(27), x(28).replace(",", ""), x(29), x(30).replace(",", ""), x(25), x(26).replace(",", ""), x(9), x(8).replace(",", ""), x(97), x(52).replace(",", ""), x(60), x(61).replace(",", ""), x(65).replace(",", ""), x(21), x(22).replace(",", "")))).
                             persist(StorageLevel.MEMORY_ONLY_SER)

    var itemAttributesListRDD = new ListBuffer[org.apache.spark.rdd.RDD[(String, (String, String, String, String, String, String, String, String, String, String, String, String, String, String, String, String))]]

    /*
     * Framing the department, category & sub-category filters and filtering the item_dim RDD and union the same into single RDD
     */

    var allCatgInd = true

    var allSubCatgInd = true

    for (dptCatSubItr <- deptCatSubCatRDD) {

      if (!dptCatSubItr._1.isEmpty()) {
        if (!(dptCatSubItr._2 == "ALL" || dptCatSubItr._2.isEmpty())) {
          allCatgInd = false
          if (!(dptCatSubItr._3 == "ALL" || dptCatSubItr._3.isEmpty())) {
            allSubCatgInd = false
          }
        }
      } else {
        System.err.println("Product Universe Error: Department number not found" + dptCatSubItr._1)
        System.exit(1)
      }

      val itemListRDD = {

        if (allCatgInd == false) {
          if (allSubCatgInd == false) {
            itemDimRDD.filter(x => x._2._1 == dptCatSubItr._1 && x._2._2 == dptCatSubItr._2 && x._2._6 == dptCatSubItr._3)
          } else {
            itemDimRDD.filter(x => x._2._1 == dptCatSubItr._1 && x._2._2 == dptCatSubItr._2)
          }
        } else {
          itemDimRDD.filter(x => x._2._1 == dptCatSubItr._1)
        }
      }

      itemAttributesListRDD += itemListRDD
    }

    val mergeItemAttributesRDD = sc.union(itemAttributesListRDD)

    mergeItemAttributesRDD.persist(StorageLevel.MEMORY_ONLY_SER)

    val mdsFamIdHashmap = mergeItemAttributesRDD.map(x => (x._1, 1)).collectAsMap

    itemDimRDD.unpersist() // ItemDim persist check

    /*
     * Read the partitioned item_str_week sales table for the given departments and walmart weeks (current week excluded)
     * and create sales RDD with the columns scan_id, sales, units, store_nbr and wm_yr_wk_nbr and union the same into single RDD
     * 
     * Read the partitioned sku_dly_pos sales table for the given departments in current week (POS store count calculation)
     * and create sales RDD with the columns scan_id, sales, units, store_nbr and wm_yr_wk_nbr and union the same into single RDD
     */

    val scanHdfsPath = args(15)

    val skuDlyHdfsPath = args(16)

    val deptColumn = args(17)

    val weekNameColumn = args(18)

    val hadoopconf = sc.hadoopConfiguration

    val fs = org.apache.hadoop.fs.FileSystem.get(hadoopconf)

    var mergeDeptSalesWeekRDDList = new ListBuffer[org.apache.spark.rdd.RDD[((String), (Array[Double], Array[Int]))]]
    
    val scanIdListRDD = new ListBuffer[org.apache.spark.rdd.RDD[(String, Int)]]

    val bcastMdsFamIdItemMap = sc.broadcast(mdsFamIdHashmap)

    for (deptNo <- deptNum)
      for (wmtweekNo <- customWmtWkSet) {
        
        var scanHdfsFileName = scanHdfsPath + deptColumn + "=" + deptNo + "/" + weekNameColumn + "=" + wmtweekNo

        var hdfsPathExists = fs.exists(new org.apache.hadoop.fs.Path(scanHdfsFileName))

        if (hdfsPathExists) {

          val scanScalesRDD = sc.sequenceFile[BytesWritable, String](scanHdfsFileName)

          val inputScanSalesRDD = scanScalesRDD.map(x => x._2.split("\01")).
                                                map(x => ((x(0)), (Array(x(2).toDouble, x(3).toDouble), Array(x(1).toInt, wmtweekNo.toInt))))

          mergeDeptSalesWeekRDDList += (inputScanSalesRDD)
        }
      }

    val mergeSalesRDD = sc.union(mergeDeptSalesWeekRDDList)
    
    /*
     * Broadcast the mds_fam_id to filter the item sales RDD 
     */

    val scanAggRDD = mergeSalesRDD.filter(x => bcastMdsFamIdItemMap.value.contains(x._1))

    /*
     * Input Combiner is a datatype which holds the sales & units in an Array and store_nbr & wm_yr_wk_nbr in another Array
     */

    type inputCombiner = (Array[Double], Array[Int])

    /*
     * Output Combiner is a datatype which holds the aggregated sales & units in an Array and 
     * total store cnt, first & last week sold in an Array and 
     * distinct weeks in a Set and
     * distinct stores in a Set and 
     * POS store cnt in another Set
     */

    type outputCombiner = (Array[Double], Array[Int], Set[Int], Set[Int], Set[Int])

    /**
     * Method to return aggregated sales, units, total store cnt, first week sold, last week sold,
     * total distinct weeks sold, avg week sold in a RDD
     * using AggregateByKey function
     */

    def mergeValues(aggregator: outputCombiner, inputScanValues: inputCombiner): (outputCombiner) = {

        aggregator._1(0) = aggregator._1(0) + inputScanValues._1(0) //total sales
        aggregator._1(1) = aggregator._1(1) + inputScanValues._1(1) //total units
        aggregator._2(0) += 1 //total store cnt
        aggregator._3 += inputScanValues._2(1) // distinct weeks
        aggregator._4 += inputScanValues._2(0) // distinct stores
        aggregator._2(1) = min(aggregator._2(1), inputScanValues._2(1)) // first week sold
        aggregator._2(2) = max(aggregator._2(2), inputScanValues._2(1)) // last week sold
        aggregator._5 += inputScanValues._2(0)

      return (aggregator)
    }

    def mergeAggregator(aggregator1: outputCombiner, aggregator2: outputCombiner): (outputCombiner) = {

      return (Array(aggregator1._1(0) + aggregator2._1(0), aggregator1._1(1) + aggregator2._1(1)), Array(aggregator1._2(0) + aggregator2._2(0), min(aggregator1._2(1), aggregator2._2(1)), max(aggregator1._2(2), aggregator2._2(2))), aggregator1._3 ++ aggregator2._3, aggregator1._4 ++ aggregator2._4, aggregator1._5 ++ aggregator2._5)
    }

    val scanMetricsRDD = scanAggRDD.aggregateByKey((Array(0.0, 0.0), Array(0, 999999, 0), Set[Int](), Set[Int](), Set[Int]()))(mergeValues, mergeAggregator)

    val salesMetricsRDD = scanMetricsRDD.map(x => (((x._1), ("%.3f".format(x._2._1(0)), x._2._1(1).toString, x._2._2(1).toString, x._2._2(2).toString, "%.3f".format((x._2._2(0) / x._2._4.size.toDouble)), (x._2._3.size).toString, (x._2._5.size).toString))))

    /*
     * Sales RDD is joined with Item Attributes RDD to get the item attribute sales metrics RDD
     */

    val itemSalesMetricsRDD = mergeItemAttributesRDD.join(salesMetricsRDD)
    
    val mdsFamIdSalesHashmap = itemSalesMetricsRDD.map(x => (x._1, 1)).collectAsMap
    
    val bcastMdsFamIdSalesItemMap = sc.broadcast(mdsFamIdSalesHashmap)

    /*
     * Creating PrimeItemRDD with PrimeXrefItemNbr, Sales, Item1Desc, SigningDesc
     * with NULL PrimeXrefItemNbr removed 
     */

    val primeItemRDD = itemSalesMetricsRDD.map(x => ((x._2._1._10), (x._2._2._1, x._2._1._9, x._2._1._11))).
                                           filter(x => x._1 != """\N""").
                                           persist(StorageLevel.MEMORY_ONLY_SER)

    val primeItemDescRDD = primeItemRDD.map(x => ((x._1), (x._2._1, x._2._2))).
                                        filter(x => x._2._2 != """\N""" || x._2._2 != "")

    val primeSigningDescRDD = primeItemRDD.map(x => ((x._1), (x._2._1, x._2._3))).
                                           filter(x => x._2._2 != """\N"""  || x._2._2 != "")

    /*
     * Grouping all the Item1Desc, SigningDesc occurence for same PrimeXrefItemNbr 
     */

    val primeSignItemDescRDD = primeItemDescRDD.cogroup(primeSigningDescRDD)

    /*
     * Finding the top sold Item1Desc and SigningDesc for each PrimeXrefItemNbr
     */

    val primeMaxSalesDesc = primeSignItemDescRDD.map(x => ((x._1), (x._2._1.toList.maxBy(_._1.toDouble), x._2._2.toList.maxBy(_._1.toDouble))))

    val primeXrefDescRDD = primeMaxSalesDesc.map(x => ((x._1), (x._2._1._2, x._2._2._2)))

    val primeItemSalesMetricsRDD = itemSalesMetricsRDD.map(x => ((x._2._1._10), ((x._1, x._2._1._1, x._2._1._2, x._2._1._3, x._2._1._4, x._2._1._5, x._2._1._6, x._2._1._7, x._2._1._8, x._2._1._9, x._2._1._11, x._2._1._12, x._2._1._13, x._2._1._14, x._2._1._15, x._2._1._16), (x._2._2))))

    val itemPrimeSalesMetricsRDD = primeItemSalesMetricsRDD.
                                   leftOuterJoin(primeXrefDescRDD).
                                   map(x => ((x._1), ((x._2._1), (x._2._2 match { case Some(y) => { (y._1.toString(), y._2.toString()) } case None => { ("", "") } }))))


    /*
     * Creating itemAttrSalesMetricsRDD with all Item Attributes, PrimeXrefItemDesc, PrimeXrefSigningDesc, Sales Metrics  
     */

    val itemAttrSalesMetricsRDD = itemPrimeSalesMetricsRDD.map(x => ((x._2._1._1._1), ((x._2._1._1._2, x._2._1._1._3, x._2._1._1._4, x._2._1._1._5, x._2._1._1._6, x._2._1._1._7, x._2._1._1._8, x._2._1._1._9, x._2._1._1._10, x._1, x._2._1._1._11, x._2._1._1._12, x._2._1._1._13, x._2._1._1._14, x._2._1._1._15, x._2._1._1._16, x._2._2._1, x._2._2._2), (x._2._1._2._1, x._2._1._2._2, x._2._1._2._3, x._2._1._2._4, x._2._1._2._5, x._2._1._2._6, x._2._1._2._7))))
    

    /*
     * Read the partitioned current_traited_str table for the given department and populate current_traited_str_cnt 
     * for each scan_id in sales table built for custom time range
     */

    var currTraitedRDDList = new ListBuffer[org.apache.spark.rdd.RDD[(String, Int)]]
    var currTraitedDeptRDDList = new ListBuffer[org.apache.spark.rdd.RDD[(BytesWritable, String)]]

    val currTraitedHdfsPath = args(19)

    for (deptNo <- deptNum) {

      var hdfsFileName = currTraitedHdfsPath + deptColumn + "=" + deptNo

      var hdfsPathExists = fs.exists(new org.apache.hadoop.fs.Path(hdfsFileName))

      if (hdfsPathExists) {
        
        val currTraitedRDD = sc.sequenceFile[BytesWritable, String](hdfsFileName)
        currTraitedDeptRDDList += currTraitedRDD
      }
    }

    for (currTraitedtIter <- currTraitedDeptRDDList) {

      currTraitedRDDList += currTraitedtIter.map(x => x._2.split('\01')).
                                             map(x => (x(0), x(1).toInt)).
                                             filter(x => bcastMdsFamIdSalesItemMap.value.contains(x._1))
    }

    val currTraitedRDD = sc.union(currTraitedRDDList)

    def currAvgMergeValues(aggregator: Set[Int], inputScanValues: Int): Set[Int] = {
      
      return (aggregator + inputScanValues)
    }

    def currAvgmergeAggregator(aggregator1: Set[Int], aggregator2: Set[Int]): Set[Int] = {
      
      return (aggregator1 ++ aggregator2)
    }

    val currTraitedClusterRDD = currTraitedRDD.aggregateByKey(Set[Int]())(currAvgMergeValues, currAvgmergeAggregator)

    val currTraitedStrCnt = currTraitedClusterRDD.map(x => (x._1, x._2.size.toString))

    /*
     * Read the partitioned avg_valid_str table for the given department and Walmart weeks
     * and populate avg_valid_str_cnt for each scan_id in sales table built for custom time range
     */

    val avgValidHdfsPath = args(20)

    var avgValidRDDList = new ListBuffer[org.apache.spark.rdd.RDD[(String, Int)]]
    var avgValidDeptWeekRDDList = new ListBuffer[org.apache.spark.rdd.RDD[(BytesWritable, String)]]

    for (deptNo <- deptNum)
      for (wmtweekNo <- customWmtWkSet) {
          
          var hdfsFileName = avgValidHdfsPath + deptColumn + "=" + deptNo + "/" + weekNameColumn + "=" + wmtweekNo //avg_valid_str table has wm_yr_wk_id!!

          var hdfsPathExists = fs.exists(new org.apache.hadoop.fs.Path(hdfsFileName))

          if (hdfsPathExists) {
            
            val indAvgValidRDD = sc.sequenceFile[BytesWritable, String](hdfsFileName)
            avgValidDeptWeekRDDList += indAvgValidRDD
          }
      }

    for (avgValidIter <- avgValidDeptWeekRDDList) {

      avgValidRDDList += avgValidIter.map(x => x._2.split('\01')).
                                      map(x => (x(0), x(1).toInt)).
                                      filter(x => bcastMdsFamIdSalesItemMap.value.contains(x._1))
    }

    val avgValidRDD = sc.union(avgValidRDDList)

    val avgValidClusterRDD = avgValidRDD.aggregateByKey(Set[Int]())(currAvgMergeValues, currAvgmergeAggregator)

    val avgValidStrCnt = avgValidClusterRDD.map(x => (x._1, x._2.size.toString))
    
    /*
     * Read the partitioned inv_modular_flag table for the given department and Walmart weeks
     * and populate modular flag (1 indicates item is present in modular for atleast 1 week within the custome time range) 
     * for each scan_id in sales table built for custom time range
     */
    
    val invModularFlagHdfsPath = args(21)

    var invModularRDDList = new ListBuffer[org.apache.spark.rdd.RDD[(String, Int)]]
    var invModularDeptWeekRDDList = new ListBuffer[org.apache.spark.rdd.RDD[(BytesWritable, String)]]

    for (deptNo <- deptNum)
      for (wmtweekNo <- customWmtWkSet) {
          
          var hdfsFileName = invModularFlagHdfsPath + deptColumn + "=" + deptNo + "/" + weekNameColumn + "=" + wmtweekNo

          var hdfsPathExists = fs.exists(new org.apache.hadoop.fs.Path(hdfsFileName))

          if (hdfsPathExists) {
            
            val invModRDD = sc.sequenceFile[BytesWritable, String](hdfsFileName)
            invModularDeptWeekRDDList += invModRDD
          }
      }

    for (invModIter <- invModularDeptWeekRDDList) {

      invModularRDDList += invModIter.map(x => x._2.split('\01')).
                                      filter(x => x(1) == "1" && bcastMdsFamIdSalesItemMap.value.contains(x(0))).
                                      map(x => (x(0), x(1).toInt))
    }
    
    val invModFlagRDD = sc.union(invModularRDDList).distinct

    val prodUnivMetricsRDD = itemAttrSalesMetricsRDD.
                             leftOuterJoin(currTraitedStrCnt).
                             map(x => ((x._1),((x._2._1),(x._2._2 match { case Some(y) => {y.toString()} case None => {""}})))).                             
                             leftOuterJoin(avgValidStrCnt).
                             map(x => ((x._1),((x._2._1),(x._2._2 match { case Some(y) => {y.toString()} case None => {""}})))).
                             leftOuterJoin(invModFlagRDD).
                             map(x => ((x._1),((x._2._1),(x._2._2 match { case Some(y) => {y.toString()} case None => {"0"}}))))
                     

    val prodUnivMetricsFile = prodUnivMetricsRDD.map(x => x._1 + "," + "" + "," + "" + "," + "" + "," + x._2._2 + "," + x._2._1._1._1._1._1 + "," + x._2._1._1._1._1._4 + 
        "," + x._2._1._1._1._1._5 + "," + x._2._1._1._1._1._2 + "," + x._2._1._1._1._1._3 + "," + x._2._1._1._1._1._6 + "," + x._2._1._1._1._1._7 + "," + customStartWmtWk + 
        "," + customEndWmtWk + "," + x._2._1._1._1._1._8 + "," + x._2._1._1._1._1._9 + "," + x._2._1._1._1._1._10 + "," + x._2._1._1._1._1._17 + "," + x._2._1._1._1._1._11 + 
        "," + x._2._1._1._1._1._18 + "," + x._2._1._1._1._1._12 + "," + x._2._1._1._1._1._13 + "," + x._2._1._1._1._1._14 + "," + x._2._1._1._1._1._15 + 
        "," + x._2._1._1._1._1._16 + "," + x._2._1._1._1._2._1 + "," + x._2._1._1._1._2._2 + "," + x._2._1._1._1._2._7 + "," + x._2._1._1._2 + "," + x._2._1._2 + 
        "," + x._2._1._1._1._2._5 + ","  + x._2._1._1._1._2._3 + "," + x._2._1._1._1._2._4 + "," + x._2._1._1._1._2._6);

    prodUnivMetricsFile.saveAsTextFile(args(22))
    
    mergeItemAttributesRDD.unpersist()
    
    primeItemRDD.unpersist()
    
    sc.stop
  }
}