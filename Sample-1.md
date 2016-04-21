

package com.walmart.ao.cdsb

import org.apache.spark.{ SparkContext, SparkConf }
import org.apache.spark.SparkContext._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.io._
import java.util.Calendar
import java.text.SimpleDateFormat
import au.com.bytecode.opencsv.CSVReader
import java.io.StringReader
import scala.collection.mutable.Map
import scala.collection.mutable.Set
import org.apache.spark.sql.hive.HiveContext
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path

object CDSBStopLightReports {

  def main(args: Array[String]): Unit = {

    val sparkConf = new SparkConf()
      .setAppName("CDSB File Generation " + args(4))
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.broadcast.factory", s"org.apache.spark.broadcast.${args(0)}BroadcastFactory")
      .set("spark.broadcast.blockSize", args(1))
      .set("spark.storage.memoryFraction", args(2))
      .set("spark.shuffle.memoryFraction", args(3))

    val sc = new SparkContext(sparkConf)

    // The Custom time ranges and Project ID to be passed from Oozie (Got from UI)

    val assort_id = args(4)
    val assort_cap_id = args(5)
    val bdl_schema = args(6)
    val calendar_start_date = args(7)
    val wm_custom_start_week = args(8).toInt
    val wm_custom_end_week = args(9).toInt
    val cdsb_output_hdfs_path = args(10)
    val assort_details_table = args(11)
    val store_cluster_input_file = args(12)
    val node_list_input_file = args(13)
    val calendar_dim_table = args(14)

    val hiveContext = new HiveContext(sc)
    hiveContext.setConf("hive.metastore.sasl.enabled", "true")
    hiveContext.setConf("hive.server2.authentication", "KERBEROS")
    hiveContext.setConf("hive.metastore.kerberos.principal", args(15))
    hiveContext.setConf("hive.server2.authentication.kerberos.principal", args(16))

    import hiveContext._

    // Below logic to derive the current date which in turn used to retrieve data from Calender Dim

    val current_date_time = Calendar.getInstance().getTime()

    val formatter = new SimpleDateFormat("yyyy-MM-dd")

    val curr_date = formatter.format(current_date_time)

    // Read the variables calendar_date, wm_ly_comp_date, wm_year_wk_nbr from calender_dim table from year 2010-01-01 to curr_date

    // Below has logic to derive the last year comparable Walmart weeks for the given time range

    val calend_dim_rdd = sc.textFile(calendar_dim_table)

    val calendar_dim = calend_dim_rdd.map(x => x.split('\01')).
      map(x => (x(1), x(40), x(46))).
      filter(x => x._1 >= calendar_start_date && x._1 <= curr_date).
      map(x => (x._1, x._2, x._3.toInt)).
      persist(StorageLevel.MEMORY_ONLY)

    val comp_ly_start_date = calendar_dim.filter(x => x._3 == wm_custom_start_week).map(x => x._2).sortBy(x => x, true).first()

    val comp_ly_end_date = calendar_dim.filter(x => x._3 == wm_custom_end_week).map(x => x._2).sortBy(x => x, false).first()

    val wm_comp_ly_start_week = calendar_dim.filter(x => x._1 == comp_ly_start_date).map(x => x._3).distinct().first

    val wm_comp_ly_end_week = calendar_dim.filter(x => x._1 == comp_ly_end_date).map(x => x._3).distinct().first

    calendar_dim.unpersist()

    // Read the assort_details table to retrieve the Project Description

    val project_desc = sc.sequenceFile[BytesWritable, String](assort_details_table + "/" + "assort_id" + "=" + assort_id + "/").
      //val project_desc = sc.sequenceFile[BytesWritable, String](assort_details_table + "/" + "assort_id" + "=" + "436" + "/").
      map(x => x._2.split('\01')).
      map(x => x(0)).collect()(0)

    // Read the input file containing the Store Number and Store Cluster Information 

    // val storCluster = sc.textFile("/user/bnagar2/storCluster")

    val hadoopConf = sc.hadoopConfiguration
    val fileSystem = FileSystem.get(hadoopConf)
    val store_cluster_exists = fileSystem.exists(new Path(store_cluster_input_file))

    val storCluster = if (store_cluster_exists == true) sc.textFile(store_cluster_input_file) else sc.emptyRDD

    val storClustlines = storCluster.distinct().
      map(line => {
        val reader = new CSVReader(new StringReader(line))
        reader.readNext()
      }).
      map(x => (x(0).toInt, x(1))).
      persist(StorageLevel.MEMORY_ONLY)

    val storClustArr_Rdd_dupl = storClustlines.map(x => x._1)
    val storClustArr_Rdd_dupl_cnt = storClustArr_Rdd_dupl.count()
    val storClustArr_Rdd_wodupl = storClustArr_Rdd_dupl.distinct()
    val storClustArr_Rdd_wodupl_cnt = storClustArr_Rdd_wodupl.count()

    if (storClustArr_Rdd_wodupl_cnt != storClustArr_Rdd_dupl_cnt) {
      System.err.println("Error : Store Numbers are duplicated in the Store Cluster File. Please request user to remove duplicates and re-submit")
      System.exit(1)
    }

    val storClustMap = storClustlines.collectAsMap

    val storClustArr = storClustlines.map(x => x._2).distinct().collect()

    var natl_found = false

    var natl_clust_name = "NATIONAL"

    for (x <- storClustArr if natl_found == false) {
      if (x.toUpperCase() == natl_clust_name)
        natl_found = true
    }

    var stor_clus_Empty = false
    var def_Cluster = "~"

    if (storClustArr_Rdd_wodupl_cnt == 0) {
      stor_clus_Empty = true
      def_Cluster = natl_clust_name
    }

    storClustlines.unpersist()

    val brcast_storClustMap = sc.broadcast(storClustMap)
    val brcast_def_Cluster = sc.broadcast(def_Cluster)
    val brcast_natl_clust_name = sc.broadcast(natl_clust_name)

    val all_node_label = "ALL NODES"

    val brcast_all_node_label = sc.broadcast(all_node_label)

    // Read the input file containing the Rollup_ID, Rollup_ID_Group and the Multi-Level Nodes
    // Below line added for local testing
    val inputFile = sc.textFile(node_list_input_file)

    // Below generates an RDD with (rollup_id : Long, rollup_id_Group : String, level_node : Array[String])

    val lines = inputFile.distinct().
      map(line => {
        val reader = new CSVReader(new StringReader(line))
        reader.readNext()
      }).
      map(x => (x(0).toLong, x(1), Array(x(2), x(3), x(4), x(5), x(6), x(7), x(8), x(9),
        x(10), x(11), x(12), x(13), x(14), x(15), x(16), x(17), x(18), x(19),
        x(20), x(21), x(22), x(23), x(24), x(25), x(26))))
    lines.persist(StorageLevel.MEMORY_ONLY)

    val rollup_id_rdd = lines.map(x => x._1)
    val rollup_id_dupl_cnt = rollup_id_rdd.count()
    val rollup_id_wodupl = rollup_id_rdd.distinct()
    val rollup_id_wodupl_cnt = rollup_id_wodupl.count()

    if (rollup_id_wodupl_cnt != rollup_id_dupl_cnt) {
      System.err.println("Loyalty Error : Rollup IDs are duplicated in the input Item File with different node values or rollup_group values. Please request user to remove duplicates and re-submit")
      System.exit(1)
    }

    val level_array = new Array[Long](25)
    val level_0_count = lines.count()
    level_array(0) = lines.filter(input_RollupID => input_RollupID._3(0).trim == "").count()
    level_array(1) = lines.filter(input_RollupID => input_RollupID._3(1).trim == "").count()
    level_array(2) = lines.filter(input_RollupID => input_RollupID._3(2).trim == "").count()
    level_array(3) = lines.filter(input_RollupID => input_RollupID._3(3).trim == "").count()
    level_array(4) = lines.filter(input_RollupID => input_RollupID._3(4).trim == "").count()
    level_array(5) = lines.filter(input_RollupID => input_RollupID._3(5).trim == "").count()
    level_array(6) = lines.filter(input_RollupID => input_RollupID._3(6).trim == "").count()
    level_array(7) = lines.filter(input_RollupID => input_RollupID._3(7).trim == "").count()
    level_array(8) = lines.filter(input_RollupID => input_RollupID._3(8).trim == "").count()
    level_array(9) = lines.filter(input_RollupID => input_RollupID._3(9).trim == "").count()
    level_array(10) = lines.filter(input_RollupID => input_RollupID._3(10).trim == "").count()
    level_array(11) = lines.filter(input_RollupID => input_RollupID._3(11).trim == "").count()
    level_array(12) = lines.filter(input_RollupID => input_RollupID._3(12).trim == "").count()
    level_array(13) = lines.filter(input_RollupID => input_RollupID._3(13).trim == "").count()
    level_array(14) = lines.filter(input_RollupID => input_RollupID._3(14).trim == "").count()
    level_array(15) = lines.filter(input_RollupID => input_RollupID._3(15).trim == "").count()
    level_array(16) = lines.filter(input_RollupID => input_RollupID._3(16).trim == "").count()
    level_array(17) = lines.filter(input_RollupID => input_RollupID._3(17).trim == "").count()
    level_array(18) = lines.filter(input_RollupID => input_RollupID._3(18).trim == "").count()
    level_array(19) = lines.filter(input_RollupID => input_RollupID._3(19).trim == "").count()
    level_array(20) = lines.filter(input_RollupID => input_RollupID._3(20).trim == "").count()
    level_array(21) = lines.filter(input_RollupID => input_RollupID._3(21).trim == "").count()
    level_array(22) = lines.filter(input_RollupID => input_RollupID._3(22).trim == "").count()
    level_array(23) = lines.filter(input_RollupID => input_RollupID._3(23).trim == "").count()
    level_array(24) = lines.filter(input_RollupID => input_RollupID._3(24).trim == "").count()

    var max_level_count = 0

    for (iter_i <- 0 to (level_array.length - 1)) {
      if (level_array(iter_i) != level_0_count)
        max_level_count = iter_i + 1
    }

    // Below RDD has layout of (rollup_id : Long, refined_level_node : Array [String])

    val refined_input_rdd = lines.map(input_RollupID => {

      val level_node_value = new Array[String](max_level_count + 1)

      // Generation of all nodes
      level_node_value(0) = brcast_all_node_label.value

      for (y <- 0 to (max_level_count - 1))
        level_node_value(y + 1) = input_RollupID._3(y)

      (input_RollupID._1, level_node_value.zipWithIndex)

    })

    val rollup_id_node_map = refined_input_rdd.collectAsMap

    lines.unpersist()

    val brcast_rollup_id_node_map = sc.broadcast(rollup_id_node_map)

    // Read the input project BDL containing the Sales Information

    val input_hive_bdl = hiveContext.sql("""
 SELECT
       store_nbr,
       visit_nbr,
       visit_date,
       rollup_id,
       retail_price,
       unit_qty,
       wm_year_wk_nbr,
       (CASE WHEN (household_id IS NOT NULL and identified_cust_ind='Y') THEN household_id else 0 end)
FROM """ + bdl_schema + """.cust_scan_category_""" + assort_id +
      """ where (wm_year_wk_nbr >= """ + wm_custom_start_week + """ and wm_year_wk_nbr <= """ + wm_custom_end_week + """) or 
(wm_year_wk_nbr >= """ + wm_comp_ly_start_week + """ and wm_year_wk_nbr <= """ + wm_comp_ly_end_week +
      """)""")

    val input_bdl_rdd = input_hive_bdl.map(x => (x.getInt(0), x.getLong(1), x.getString(2), x.getLong(3), x.getDouble(4), x.getDouble(5), x.getInt(6), x.getInt(7)))

    // Generates RDD with store_nbr, visit_nbr, visit_date as Key and Value being node_list, store_cluster, retail_price, unit_qty, TY indicator (1 - This Year 2 - Last Comparable Year  3 - Any Overlapping period), household_id, Traced Indicator (1 - Traced; 2 - UnTraced)                               
    val input_node_bdl_rdd = input_bdl_rdd.filter(x => brcast_rollup_id_node_map.value.contains(x._4)).
      map(x => ((x._1, x._2, x._3), (brcast_rollup_id_node_map.value(x._4), brcast_storClustMap.value.getOrElse(x._1, brcast_def_Cluster.value), x._5, x._6, if ((x._7 >= wm_custom_start_week && x._7 <= wm_custom_end_week) && (x._7 >= wm_comp_ly_start_week && x._7 <= wm_comp_ly_end_week)) 3.toShort else if (x._7 >= wm_custom_start_week && x._7 <= wm_custom_end_week) 1.toShort else 2.toShort, x._8, if (x._8 != 0) 1.toShort else 2.toShort)))

    // Input collector is a data type which in turn holds the node_list, store_cluster, retail_price, unit_qty, TY_Indicator, Household_id, Traced Indicator

    type input_Collector = (Array[(String, Int)], String, Double, Double, Short, Int, Short)

    // Output collector is a data type which holds Map with Key being node and level_no and value being retail_price, units
    // The rest of the columns being Store Cluster, TY_IND, House_hold_id, Traced Indicator

    type output_Collector = (Map[Tuple2[String, Int], Tuple2[Double, Double]], String, Short, Int, Short)

    def mergeValue(collector: output_Collector, input_node_bdl_rdd_value: input_Collector): output_Collector = {

      val (node_list, stor_cluster, retail_price, unit_qty, ty_ind, household_id, traced_ind) = input_node_bdl_rdd_value

      for (x <- node_list) {
        if (collector._1.contains(x))
          collector._1(x) = (collector._1(x)._1 + retail_price, collector._1(x)._2 + unit_qty)
        else
          collector._1 += (x -> (retail_price, unit_qty))
      }

      return ((collector._1, stor_cluster, ty_ind, household_id, traced_ind))
    }

    def mergeCombiners(collector1: output_Collector, collector2: output_Collector): output_Collector = {

      val (node_map1, stor_cluster1, ty_ind1, household_id1, traced_ind1) = collector1
      val (node_map2, stor_cluster2, ty_ind2, household_id2, traced_ind2) = collector2

      // Merge the Node and corresponding values from different collectors

      val merge_nodes = {
        (node_map1.keySet ++ node_map2.keySet).map(i => {

          val key1_value = node_map1.getOrElse(i, (0.0, 0.0))
          val key2_value = node_map2.getOrElse(i, (0.0, 0.0))

          val sum_retail_price = key1_value._1 + key2_value._1
          val sum_unit_qty = key1_value._2 + key2_value._2

          (i, (sum_retail_price, sum_unit_qty))

        })
      }.toMap

      var merge_node_map = Map[Tuple2[String, Int], Tuple2[Double, Double]]() ++= merge_nodes

      val stor_cluster = if (stor_cluster1 > stor_cluster2)
        stor_cluster1
      else
        stor_cluster2

      val ty_ind = if (ty_ind1 > ty_ind2)
        ty_ind1
      else
        ty_ind2

      val house_hold_id = if (household_id1 > household_id2)
        household_id1
      else
        household_id2

      val traced_ind = if (traced_ind1 > traced_ind2)
        traced_ind1
      else
        traced_ind2

      return ((merge_node_map, stor_cluster, ty_ind, house_hold_id, traced_ind))

    }

    val visit_node_rdd = input_node_bdl_rdd.aggregateByKey(Map[Tuple2[String, Int], Tuple2[Double, Double]](), "", 0.toShort, -999999999, 0.toShort)(mergeValue, mergeCombiners)

    // Build a RDD with Key as Store_Cluster, Node Level Map with retail price and quantity and
    // value being TY_IND, House_hold_id, Traced Indicator, Visit_Count (Each Row is a individual visit)

    val node_cluster_household_rdd = visit_node_rdd.map(x => ((x._2._2, x._2._1), (x._2._3, x._2._4, x._2._5, 1l))).
      flatMap(x => x._1._2.map(y => ((x._1._1, y._1._2, y._1._1, x._2._2, x._2._1), // Key is Store_Cluster, Level_No, Node_Name, Household ID, TY_LY_Indicator 
        (y._2._1, // Sales
          y._2._2, // Units
          x._2._4, // Visits
          if (x._2._3 == 1) y._2._1 else 0.0, // Traced Sales
          if (x._2._3 == 1) y._2._2 else 0.0, // Traced Units
          if (x._2._3 == 1) x._2._4 else 0l // Traced Visits 
          ))))

    // Below RDD reduces the data so that each row is unique for a household for the given combination of Store Cluster, and Level / Node.                                                                             
    val node_cluster_household_aggr_rdd_partial = node_cluster_household_rdd.reduceByKey({ case ((x1, x2, x3, x4, x5, x6), (y1, y2, y3, y4, y5, y6)) => (x1 + y1, x2 + y2, x3 + y3, x4 + y4, x5 + y5, x6 + y6) })
    // Below generates the data at National level
    val node_cluster_household_aggr_rdd =
      if (stor_clus_Empty == false && natl_found == false) {
        node_cluster_household_aggr_rdd_partial.
          map(x => ((brcast_natl_clust_name.value, x._1._2, x._1._3, x._1._4, x._1._5), (x._2))).
          reduceByKey({ case ((x1, x2, x3, x4, x5, x6), (y1, y2, y3, y4, y5, y6)) => (x1 + y1, x2 + y2, x3 + y3, x4 + y4, x5 + y5, x6 + y6) }).
          union(node_cluster_household_aggr_rdd_partial.filter(x => x._1._1 != "~"))
      } else
        node_cluster_household_aggr_rdd_partial

    //val node_cluster_household_aggr_rdd = node_cluster_household_aggr_rdd_partial.filter(x => x._1._1 != "~").
    // union(node_cluster_household_aggr_rdd_national).
    node_cluster_household_aggr_rdd.persist(StorageLevel.DISK_ONLY)

    //val node_natl_level_aggr_rdd: org.apache.spark.rdd.RDD[((String, Int, String), (Double, Double, Double, Double, Double, Double, Double, Double, Double, Double, Double, Double, Double, Double))] =

    val node_natl_cluster_metrics_rdd = node_cluster_household_aggr_rdd.map(x => ((x._1._1, x._1._2, x._1._3), // Key is Store_Cluster, Level_No, Node_Name
      (if (x._1._5 == 1 || x._1._5 == 3) x._2._1 else 0.0, // TY Sales
        if (x._1._5 == 2 || x._1._5 == 3) x._2._1 else 0.0, // LY Sales
        if (x._1._5 == 1 || x._1._5 == 3) x._2._2 else 0.0, // TY Units
        if (x._1._5 == 2 || x._1._5 == 3) x._2._2 else 0.0, // LY Units
        if (x._1._5 == 1 || x._1._5 == 3) x._2._3.toDouble else 0.0, // TY Visits
        if (x._1._5 == 2 || x._1._5 == 3) x._2._3.toDouble else 0.0, // LY Visits
        if (x._1._5 == 1 || x._1._5 == 3) x._2._4 else 0.0, // TY Traced Sales
        if (x._1._5 == 2 || x._1._5 == 3) x._2._4 else 0.0, // LY Traced Sales
        if (x._1._5 == 1 || x._1._5 == 3) x._2._5 else 0.0, // TY Traced Units
        if (x._1._5 == 2 || x._1._5 == 3) x._2._5 else 0.0, // LY Traced Units
        if (x._1._5 == 1 || x._1._5 == 3) x._2._6.toDouble else 0.0, // TY Traced Visits
        if (x._1._5 == 2 || x._1._5 == 3) x._2._6.toDouble else 0.0, // LY Traced Visits
        if ((x._1._5 == 1 || x._1._5 == 3) && x._1._4 != 0) 1.0 else 0.0, // TY Household Count
        if ((x._1._5 == 2 || x._1._5 == 3) && x._1._4 != 0) 1.0 else 0.0 // LY Household Count
        ))).
      reduceByKey({ case ((x1, x2, x3, x4, x5, x6, x7, x8, x9, x10, x11, x12, x13, x14), (y1, y2, y3, y4, y5, y6, y7, y8, y9, y10, y11, y12, y13, y14)) => (x1 + y1, x2 + y2, x3 + y3, x4 + y4, x5 + y5, x6 + y6, x7 + y7, x8 + y8, x9 + y9, x10 + y10, x11 + y11, x12 + y12, x13 + y13, x14 + y14) })

    // Retrieve TY Sales, TY Household Count and LY Household Count at entire Project Level (ie All Nodes).                                                       
    val category_level_sales_household_count = node_natl_cluster_metrics_rdd.filter(x => (x._1._2 == 0) && (x._1._3 == brcast_all_node_label.value)).
      map(x => (x._1._1, (x._2._1, x._2._13, x._2._14))).
      collectAsMap

    val cdsb_derieved_common_agg_node = node_natl_cluster_metrics_rdd.map(input =>
      ((input._1), (
        (input._2._1, // Ty sales
          input._2._3, //Ty units
          input._2._7, //Ty traced sales
          input._2._9, //Ty traced units
          input._2._5, //Ty visits
          input._2._11, //Ty traced visits
          input._2._13, //Ty households
          if (input._2._3 != 0.0) input._2._1 / input._2._3 else 0.0, //average unit retail = sales/units
          if (input._2._5 != 0) input._2._3 / input._2._5 else 0.0, //average units per visits = units/visits
          if (input._2._5 != 0) input._2._1 / input._2._5 else 0.0, //average sales per visit = sales/visits
          if (input._2._1 != 0.0) input._2._7 / input._2._1 else 0.0, //captured sales = traced sales /total sales
          if (input._2._9 != 0.0) input._2._7 / input._2._9 else 0.0, //traced average unit retail = traced sales / traced units
          if (input._2._11 != 0) input._2._9 / input._2._11 else 0.0, //traced average units per visits = traced units/traced visits
          if (input._2._11 != 0) input._2._7 / input._2._11 else 0.0, //traced average sales per visits = traced sales/traced visits
          if (input._2._13 != 0) input._2._7 / input._2._13 else 0.0, // sales per household = traced sales/household
          if (input._2._13 != 0) input._2._9 / input._2._13 else 0.0, //units per household = traced units/household
          if (input._2._13 != 0) input._2._11 / input._2._13 else 0.0 //visits per household = traced visits/household
          ),
          (input._2._2, // Ly sales
            input._2._4, //Ly units
            input._2._8, //Ly traced sales
            input._2._10, //Ly traced units
            input._2._6, //Ly visits
            input._2._12, //Ly traced visits
            input._2._14, //Ly households
            if (input._2._4 != 0.0) input._2._2 / input._2._4 else 0.0, //average unit retail = sales/units
            if (input._2._6 != 0) input._2._4 / input._2._6 else 0.0, //average units per visits = units/visits
            if (input._2._6 != 0) input._2._2 / input._2._6 else 0.0, //average sales per visit = sales/visits
            if (input._2._2 != 0.0) input._2._8 / input._2._2 else 0.0, //captured sales = traced sales /total sales
            if (input._2._10 != 0.0) input._2._8 / input._2._10 else 0.0, //traced average unit retail = traced sales / traced units
            if (input._2._12 != 0) input._2._10 / input._2._12 else 0.0, //traced average units per visits = traced units/traced visits
            if (input._2._12 != 0) input._2._8 / input._2._12 else 0.0, //traced average sales per visits = traced sales/traced visits
            if (input._2._14 != 0) input._2._8 / input._2._14 else 0.0, // sales per household = traced sales/household
            if (input._2._14 != 0) input._2._10 / input._2._14 else 0.0, //units per household = traced units/household
            if (input._2._14 != 0) input._2._12 / input._2._14 else 0.0 //visits per household = traced visits/household
            ))))

    val brcast_category_attrs = sc.broadcast(category_level_sales_household_count)

    val cdsb_special_derieved_agg = cdsb_derieved_common_agg_node.map(x =>
      {

        val overall_ty_household_cnt = category_level_sales_household_count(x._1._1)._2
        val overall_ly_household_cnt = category_level_sales_household_count(x._1._1)._3
        val overall_ty_sales = category_level_sales_household_count(x._1._1)._1

        val ty_penetration = (if (overall_ty_household_cnt != 0) (x._2._1._7 / overall_ty_household_cnt) else 0.0);
        val ly_penetration = (if (overall_ly_household_cnt != 0) x._2._2._7 / overall_ly_household_cnt else 0.0);
        ((x._1),
          (
            x._2._1, //ty metrics
            x._2._2, //ly metrics
            ty_penetration, //ty penetration = total households/ total household for category
            ly_penetration, //ly penetration (not required as final column)
            //penetration yoy % change = (ty penetration % - ly penetration %)/ly penetration %
            if (ly_penetration != 0.0)
              (((ty_penetration * 100) - (ly_penetration * 100)) / (ly_penetration * 100))
            else 0.0,
            //penetration pt change = (ty penetration % - ly penetration %)
            if (overall_ty_household_cnt != 0)
              ((ty_penetration * 100) - (ly_penetration * 100))
            else 0.0,
            if (x._2._2._15 != 0.0) (x._2._1._15 - x._2._2._15) / x._2._2._15 else 0.0, //Sales/Household Pct Chg = (TY Avg Sales Per Households-LY Avg Sales Per Households)/LY Avg Sales Per Households
            if (x._2._2._17 != 0) (x._2._1._17 - x._2._2._17) / x._2._2._17 else 0.0, //Purchases/Year Pct Chg    = (TY Avg Visits Per Households-LY Avg Visits Per Households)/LY Avg Visits Per Households
            if (x._2._2._10 != 0.0) (x._2._1._10 - x._2._2._10) / x._2._2._10 else 0.0, //$/Purchase Pct Chg    = (TY Avg Sales Per Visit-LY Avg Sales Per Visit)/LY Avg Sales Per Visit
            if (x._2._2._9 != 0.0) (x._2._1._9 - x._2._2._9) / x._2._2._9 else 0.0, //Units/Purchase Pct Chg =    (TY Avg Units Per Visit-LY Avg Units Per Visit)/LY Avg Units Per Visit
            if (x._2._2._8 != 0.0) (x._2._1._8 - x._2._2._8) / x._2._2._8 else 0.0, //$/Unit Pct Chg =    (TY Avg Unit Retail-LY Avg Unit Retail)/LY Avg Unit Retail
            x._2._1._11 * 100, //% Of Traced Sales =     TY Captured Sales
            if (x._2._2._1 != 0.0) (x._2._1._1 - x._2._2._1) / x._2._2._1 else 0.0, //Yoy Sales Growth =    (TY Total Sales – LY Total Sales)/LY Total Sales
            if (overall_ty_sales != 0.0) ((x._2._1._1) / overall_ty_sales) * 100 else 0.0 //Percent Of Category Sales =    (Node sales/total category sales)*100 (Note :both values assumed to be TY )
            ))
      })

    // Sort the output by Level Number, Node Name and Cluster           
    val cdsb_special_derieved_agg_sorted = cdsb_special_derieved_agg.coalesce(1, true).sortBy(x => (x._1._2 + x._1._3 + x._1._1), true)

    cdsb_special_derieved_agg_sorted.map(x => assort_id + "," + project_desc + "," + x._1._1 + "," + x._1._2 + "," + x._1._3 + "," + wm_custom_start_week + "," + wm_custom_end_week + "," + "%.5f".format(x._2._3) + "," + "%.5f".format(x._2._5) + "," + "%.5f".format(x._2._6) + "," + "%.5f".format(x._2._7) + "," + "%.5f".format(x._2._8) + "," + "%.5f".format(x._2._9) + "," + "%.5f".format(x._2._10) + "," + "%.5f".format(x._2._11) + "," + "%.5f".format(x._2._12) + "," + "%.5f".format(x._2._13) + "," + "%.5f".format(x._2._14) + ","
      + "%.5f".format(x._2._1._1) + "," + "%.5f".format(x._2._1._2) + "," + "%.0f".format(x._2._1._5) + "," + "%.5f".format(x._2._1._8) + "," + "%.5f".format(x._2._1._9) + "," + "%.5f".format(x._2._1._10) + "," + "%.5f".format(x._2._1._3) + "," + "%.5f".format(x._2._1._11) + "," + "%.5f".format(x._2._1._4) + "," + "%.0f".format(x._2._1._6) + "," + "%.5f".format(x._2._1._12) + "," + "%.5f".format(x._2._1._13) + "," + "%.5f".format(x._2._1._14) + "," + "%.0f".format(x._2._1._7) + "," + "%.5f".format(x._2._1._15) + "," + "%.5f".format(x._2._1._16) + "," + "%.5f".format(x._2._1._17) + ","
      + "%.5f".format(x._2._2._1) + "," + "%.5f".format(x._2._2._2) + "," + "%.0f".format(x._2._2._5) + "," + "%.5f".format(x._2._2._8) + "," + "%.5f".format(x._2._2._9) + "," + "%.5f".format(x._2._2._10) + "," + "%.5f".format(x._2._2._3) + "," + "%.5f".format(x._2._2._11) + "," + "%.5f".format(x._2._2._4) + "," + "%.0f".format(x._2._2._6) + "," + "%.5f".format(x._2._2._12) + "," + "%.5f".format(x._2._2._13) + "," + "%.5f".format(x._2._2._14) + "," + "%.0f".format(x._2._2._7) + "," + "%.5f".format(x._2._2._15) + "," + "%.5f".format(x._2._2._16) + "," + "%.5f".format(x._2._2._17)).saveAsTextFile(cdsb_output_hdfs_path)
    sc.stop()
  }
}