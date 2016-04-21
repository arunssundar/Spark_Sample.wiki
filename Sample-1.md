Map_Partition


package com.ao

import java.io.IOException
import java.io.StringReader
import java.net.InetAddress
import java.net.UnknownHostException
import java.text.SimpleDateFormat
import java.util.Calendar
import scala.collection.mutable.Set
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FSDataOutputStream
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.io._
import org.apache.log4j.Logger
import org.apache.spark.Partitioner
import org.apache.spark.SparkConf
import org.apache.spark.SparkContext
import org.apache.spark.SparkContext._
import org.apache.spark.sql.hive.HiveContext
import org.apache.spark.storage.StorageLevel
import com.ao._
import au.com.bytecode.opencsv.CSVReader

case class input_bdl_key(household_id: Int, visit_date: String, visit_time: Int , cluster_name: String)

object input_bdl_key {
  implicit def orderingByHouseholdid[A <: input_bdl_key]: Ordering[A] = {
    Ordering.by(fk => (fk.household_id, fk.visit_date, fk.visit_time,fk.cluster_name))
  }
}

class householdPartitioner(partitions: Int) extends Partitioner {
  require(partitions >= 0, s"Number of partitions ($partitions) cannot be negative.")

  override def numPartitions: Int = partitions

  override def getPartition(key: Any): Int = {
    val k = key.asInstanceOf[input_bdl_key]
    k.household_id.hashCode() % numPartitions
  }
}

object multiLevelLoyalty {

  private final val TSTL = "tstl";
  private final val OSER = "oser";
  private final val CERL = "cerl";
  private val logger = Logger.getLogger(getClass().getName())
  private val oraTransact = new OraTransact();

  def main(args: Array[String]): Unit = {

    val sparkConf = new SparkConf()
      .setAppName("Loyalty Generation")
      //      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.broadcast.factory", s"org.apache.spark.broadcast.${args(1)}BroadcastFactory")
      .set("spark.broadcast.blockSize", args(2))
      .set("spark.storage.memoryFraction", args(3))
      .set("spark.shuffle.memoryFraction", args(4))
    // Below line added for local testing             
    //               .setMaster("local") 

    val sc = new SparkContext(sparkConf)

    // @transient val hiveContext = new HiveContext(sc)

    val loyalty_output_path = args(0)
    // hive Conf - hive.server2.authentication.kerberos.principal, hive/_HOST@HADOOP_DEV6.WAL-MART.COM

    var address: InetAddress = null;

    val ORACLE_SCHEMA = args(5)
    val ORACLE_UPDATE_TABLE = args(6)
    val ASSORT_CAP_ID = args(7)
    val ASSORT_ID = args(8)
    val CAP_ID = args(9)
    val CAPABILITY_STATUS_ACTIVE = args(10)
    val CAPABILITY_STATUS_DONE = args(11)
    val CAPABILITY_STATUS_MSG_TXT_ACTIVE = args(46) + " - Running - " + args(12)
    val CAPABILITY_STATUS_MSG_TXT_DONE = args(46) + " - Completed - " + args(12)
    val create_userid = args(13)
    val last_change_userid = args(13)
    val BLOB_LOOKUP_TABLE = args(14)

    // File type code and input location for CDT input file
    val LOY_CDT_IP_FILE_TYPE_CD = args(15)
    val LOYALTY_METRICS_INPUT_CSV_LOCATION1 = args(16)
    // DB Property file path 
    val dbPropFile = sc.textFile(args(17))
    val parameter_id = args(18)
    val ORACLE_TR_TABLE = args(19)

    // File type code and input location for SC input file 
    val LOY_SC_IP_FILE_TYPE_CD = args(20)

    val LOYALTY_METRICS_INPUT_CSV_LOCATION2 = args(21)
    val LOYALTY_METRICS_INPUT_CSV_FOLDER1 = args(22)
    val LOYALTY_METRICS_INPUT_CSV_FOLDER2 = args(23)
    val TOUCH_FILE_PATH = args(24)
    // File type code for inserting output file in to Oracle table
    val LOY_MET_OP_FILE_TYPE_CD = args(25)
    // Path to write loyalty output (saveAstextFile)
    val LOYALTY_TPM_OUTPUT_PATH = args(26)
    val load_type = args(27)
    val bdl_schema = args(28)
    val assort_details = args(29)
    val item_category_lookup = args(30)
    val loyalty_schema = args(31)
    var all_stor_custom_natl_flag = args(32)
    val item_category_partition = args(33)
    val HDFS_CALENDAR_PATH = args(34)
    val hive_conf = args(35)
    val split = hive_conf.split(",")
    val kerberos = split(0).toString()
    val host = split(1).toString()
    var mask_group_loyalty = false
    println(args(36))
    if (args(36).equalsIgnoreCase("true")) { mask_group_loyalty = true }
    val capability_name = args(37)
    val num_partition = args(38).toInt
    val loyalty_hash_map_size = args(39).toInt
    val loyalty_type_description = args(40).toString().split(",")
    val national_label_val = args(41)
    val custom_national_label_val = args(42)
    val default_grp_loy_label_val = args(43)
    val level_0_node_value_val = args(44)
    val default_rollup_desc_val = args(45)
    val CDT_ASSORT_CAP_ID = args(47)
    val HDFS_CAL_YR_WK_NBR_PATH = args(48)
    val assort_id = ASSORT_ID
    val job_id = ASSORT_CAP_ID
    var bool = true
    val ALLVariable = "ALL"
    val BLANKVariable = "~"
    if (load_type.equalsIgnoreCase("ADHOC")) { bool = false }
    //    if (all_stor_custom_natl_flag.equalsIgnoreCase("false")) {
    //      all_stor_custom_natl_flag = "A"
    //    } else {
    //      all_stor_custom_natl_flag = "C"
    //    }
    println("all_stor_custom_natl_flag - " + all_stor_custom_natl_flag)

    val dbProps = dbPropFile.map(x => x.split('=')).
      map(x => (x(0), x(1))).collectAsMap
    val driver = dbProps.get("DATABASE_JDBC_DRIVER") match { case Some(y) => { y.toString() } case None => { "" } }

    try {
      address = InetAddress.getLocalHost()
    } catch {
      case e1: UnknownHostException =>
        logger.error("Exception in knowing the host environment " + e1);
        e1.printStackTrace();
    }
    val (url, user, password) =
      if ((address.getHostName().toLowerCase().startsWith(OSER))) {
        (
          dbProps.get("PROD_DATABASE_URL") match { case Some(y) => { y.toString() } case None => { "" } },
          dbProps.get("PROD_DATABASE_USER") match { case Some(y) => { y.toString() } case None => { "" } },
          dbProps.get("PROD_DATABASE_PASSWORD") match { case Some(y) => { y.toString() } case None => { "" } })
      } else {
        (
          dbProps.get("DEV_DATABASE_URL") match { case Some(y) => { y.toString() } case None => { "" } },
          dbProps.get("DEV_DATABASE_USER") match { case Some(y) => { y.toString() } case None => { "" } },
          dbProps.get("DEV_DATABASE_PASSWORD") match { case Some(y) => { y.toString() } case None => { "" } })
      }

    println(url, user, password, driver)
    var update_mode = "UPDATE"

    var updateArray = Array(update_mode, ORACLE_SCHEMA, ORACLE_UPDATE_TABLE, ASSORT_CAP_ID, ASSORT_ID, CAP_ID, CAPABILITY_STATUS_ACTIVE,
      CAPABILITY_STATUS_MSG_TXT_ACTIVE, create_userid, last_change_userid, url, user.toString(), password.toString(), driver.toString())

    var oracleAction: Array[String] = new Array[String](35)
    if (bool) {
      //Updating Project table Status in Oracle database
      oracleAction = BlobFacade.doOracleBlob(updateArray);
      // Generating touch file  
      oraTransact.doTouchfileCreate(TOUCH_FILE_PATH)
    }
    var retrieve_mode = "RETRIEVE"

    // Creating input directory
    val cdt_path = new Path(LOYALTY_METRICS_INPUT_CSV_FOLDER1)
    val sc_path = new Path(LOYALTY_METRICS_INPUT_CSV_FOLDER2)

    var fileSystem: FileSystem = null;
    var config = new Configuration();
    var fsStream: FSDataOutputStream = null;
    try {
      fileSystem = FileSystem.get(config);
    } catch {
      case e1: IOException =>
        {
          logger.error("Exception in getting the Filesystem " + e1);
          config.clear();
          e1.printStackTrace();
          throw new AOException(e1.getMessage());
        }
    }

    // Grant 777 permissions to the created input directory
    fileSystem.mkdirs(cdt_path, new FsPermission(0777: Short))
    fileSystem.mkdirs(sc_path, new FsPermission(0777: Short))

    // Retrieve the CDT_INPUT_FILE BLOB from the ASSORT_CAPABILITY_FILE table to HDFS

    updateArray = Array(retrieve_mode, ORACLE_SCHEMA, BLOB_LOOKUP_TABLE, ASSORT_CAP_ID, LOY_CDT_IP_FILE_TYPE_CD, LOYALTY_METRICS_INPUT_CSV_LOCATION1, create_userid,
      url.toString(), user.toString(), password.toString(), driver.toString())

    oracleAction = BlobFacade.doOracleBlob(updateArray);

    // Retrieve the SC_INPUT_FILE BLOB from the ASSORT_CAPABILITY_FILE table to HDFS

    updateArray = Array(retrieve_mode, ORACLE_SCHEMA, BLOB_LOOKUP_TABLE, ASSORT_CAP_ID, LOY_SC_IP_FILE_TYPE_CD, LOYALTY_METRICS_INPUT_CSV_LOCATION2, create_userid,
      url.toString(), user.toString(), password.toString(), driver.toString())

    oracleAction = BlobFacade.doOracleBlob(updateArray);

    // Project ID to be passed from Oozie (Got from UI)

    val job_desc = capability_name
    val loyalty_type_desc = Array(loyalty_type_description(0), loyalty_type_description(1), loyalty_type_description(2))
    val national_label = national_label_val
    val custom_national_label = custom_national_label_val
    val default_grp_loy_label = default_grp_loy_label_val
    val level_0_node_value = level_0_node_value_val
    val default_rollup_desc = default_rollup_desc_val

    // Below flag to denote Custom National or National - All Stores would be passed from the UI

    // val all_stor_custom_natl_flag = "A"; // 'A' denotes "ALL STORES NATIONAL" and 'C' denotes "CUSTOM NATIONAL"

    // Read the assort_details table to retrieve the Project Description

    val project_desc = sc.sequenceFile[BytesWritable, String](assort_details + "/" + item_category_partition + "=" + assort_id + "/").
      map(x => x._2.split('\01')).
      map(x => x(0)).collect()(0)

    // Read the item category lookup table to retrieve the Rollup Description and Mod UPC      

    val item_categ_lookup = sc.sequenceFile[BytesWritable, String](item_category_lookup + "/" + item_category_partition + "=" + assort_id + "/*")

    // The columns rollup_id, rollup_desc, mod_upc is read from item_category_lookup

    // The \N present in MOD_UPC is replaced with blank string

    val item_categ_lookup_rdd = item_categ_lookup.map(x => x._2.split('\01')).
      map(x => (x(1).toLong, x(2), x(3).replace("\\N", "")))

    // Build a HashMap with Key being Rollup_ID and value being Rollup Description and Mod UPC 

    val rollupid_desc_map = item_categ_lookup_rdd.map(x => (x._1, (x._2, if (x._3.trim.equals("") || (!(x._3.trim matches "[0-9]*"))) x._1.toString else x._3))).collectAsMap

    // Below logic to derive the current date which in turn used to retrieve data from Calender Dim

    val current_date_time = Calendar.getInstance().getTime()

    val formatter = new SimpleDateFormat("yyyy-MM-dd")

    val curr_date = formatter.format(current_date_time)

    // Read the variables calendar_date, wm_year_wk_nbr from calender_dim table from year 2010-01-01 to curr_date

    val calend_dim_rdd = sc.textFile(HDFS_CALENDAR_PATH)
    val calendar_dim = calend_dim_rdd.map(x => x.split('\01')).
      map(x => (x(1), x(46))).
      filter(x => x._1 >= "2012-01-01" && x._1 <= curr_date).
      map(x => (x._1, x._2.toInt)).
      persist(StorageLevel.MEMORY_ONLY)

    // Below has the logic to derive the distinct Walmart weeks for the captured custom ranges                               

    // The Custom time ranges is time being hard coded below. Need to make Oracle JDBC calls to fetch the multiple custom time ranges
    // Below code needs to be iterated to capture the multiple time ranges                               

    retrieve_mode = "RETRIEVECTR"
    //Retrieve the Custom time range  from the ASSORT_CAPABILITY_PARM  table to HDFS
    var wmt_weeks_set = Set[Int]()
    if (mask_group_loyalty == false && ASSORT_CAP_ID.toInt == CDT_ASSORT_CAP_ID.toInt) {

      //      updateArray = Array(retrieve_mode, ORACLE_SCHEMA, ORACLE_TR_TABLE, ASSORT_CAP_ID, parameter_id,
      //        url.toString(), user.toString(), password.toString(), driver.toString())

      println("Cal YR WEEK")
      val cal_yr_wk_nbr_rdd = sc.sequenceFile[BytesWritable, String](HDFS_CAL_YR_WK_NBR_PATH + "/" + item_category_partition + "=" + assort_id + "/*")

      val sub_time_range_week_arr = cal_yr_wk_nbr_rdd.map(x => x._2.split('\01')).
        map(x => x(0).toInt).
        distinct().collect()

      sub_time_range_week_arr.foreach(wmt_weeks_set += _)

    } else {

      //For Loyalty CDT_ASSORT_CAP_ID = ASSORT_CAP_ID. For Substitutability CDT_ASSORT_CAP_ID is ASSORT_CAP_ID of CDT 
      updateArray = Array(retrieve_mode, ORACLE_SCHEMA, ORACLE_TR_TABLE, CDT_ASSORT_CAP_ID, parameter_id,
        url.toString(), user.toString(), password.toString(), driver.toString())

      val wm_custom_week_range: Array[String] = BlobFacade.doOracleBlob(updateArray)

      println("array " + wm_custom_week_range.size)
      println("array " + wm_custom_week_range.toList)

      for (wm_custom_week <- wm_custom_week_range; if (wm_custom_week != null)) {
        println("value" + wm_custom_week.toString())
        val wm_custom_start_week = wm_custom_week.split('|')(0).toInt
        val wm_custom_end_week = wm_custom_week.split('|')(1).toInt
        val wmt_weeks_arr = calendar_dim.filter(x => x._2 >= wm_custom_start_week && x._2 <= wm_custom_end_week).map(x => x._2).distinct
        wmt_weeks_arr.collect.foreach(wmt_weeks_set += _)
        println(wmt_weeks_set.toList)
      }
    }
    // Below converts the distinct Walmart weeks to string so that it could be passed inline in the Hive query to read the sales table

    val loy_wmt_weeks = wmt_weeks_set.mkString("(", ",", ")")

    // Read the input file containing the Store Number and Store Cluster Information

    val hadoopconf = sc.hadoopConfiguration
    val fs = org.apache.hadoop.fs.FileSystem.get(hadoopconf)

    val stor_clus_path = LOYALTY_METRICS_INPUT_CSV_LOCATION2

    val clusterFileExists = fs.exists(new org.apache.hadoop.fs.Path(stor_clus_path))

    val storClustlines: org.apache.spark.rdd.RDD[(Int, String)] =
      if (clusterFileExists) {
        val storeClustdatafile = sc.textFile(stor_clus_path)
        val cluster_header = storeClustdatafile.first() // Extract header
        val storeclustwoheader = storeClustdatafile.filter(x => x != cluster_header)

        storeclustwoheader.distinct().
          map(line => {
            val reader = new CSVReader(new StringReader(line))
            reader.readNext()
          }).
          map(x => (x(0).toInt, x(1))).
          persist(StorageLevel.MEMORY_ONLY)
      } else
        sc.emptyRDD

    val storClustArr_Rdd_dupl = storClustlines.map(x => x._1)
    val storClustArr_Rdd_dupl_cnt = storClustArr_Rdd_dupl.count()
    val storClustArr_Rdd_wodupl = storClustArr_Rdd_dupl.distinct()
    val storClustArr_Rdd_wodupl_cnt = storClustArr_Rdd_wodupl.count()

    if ((storClustArr_Rdd_wodupl_cnt != storClustArr_Rdd_dupl_cnt) && clusterFileExists) {
      System.err.println("Loyalty Error : Store Numbers are duplicated in the Store Cluster File. Please request user to remove duplicates and re-submit")
      throw new Exception("Loyalty Error : Store Numbers are duplicated in the Store Cluster File. Please request user to remove duplicates and re-submit")
      System.exit(1)
    }

    val storCluster_Map = storClustlines.collectAsMap
    val storeClustArr = storClustlines.map(x => x._2).distinct().collect()

    // Input Store Cluster File should not contain keyword National or National-Custom

    var national_ind = false

    for (x <- storeClustArr) {
      if ((x.toUpperCase() == national_label.toUpperCase()) || (x.toUpperCase() == custom_national_label.toUpperCase()))
        national_ind = true
    }

    if (national_ind && clusterFileExists) {
      System.err.println("Loyalty Error : Input Store Cluster File Contains keyword National or National-Custom. Please request user not to use National or National-Custom as the Cluster value")
      throw new Exception("Loyalty Error : Input Store Cluster File Contains keyword National or National-Custom. Please request user not to use National or National-Custom as the Cluster value")
      System.exit(1)
    }

    var cust_natl_name = ""

    if ((all_stor_custom_natl_flag.equalsIgnoreCase("false")) || (clusterFileExists == false))
      cust_natl_name = national_label
    else
      cust_natl_name = custom_national_label

    println("cust_natl_name" + cust_natl_name)

    storClustlines.unpersist()

    // Read the input file containing the Rollup_ID, Rollup_ID_Group and the Multi-Level Nodes
    // Below line added for local testing

    val inputFile = sc.textFile(LOYALTY_METRICS_INPUT_CSV_LOCATION1)

    val rollup_file_header = inputFile.first() // Extracts header record

    val inputFilewoheader = inputFile.filter(x => x != rollup_file_header)

    // Below generates an RDD with (rollup_id : Long, rollup_id_Group : String, level_node : Array[String])

    val lines = inputFilewoheader.distinct().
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
      throw new Exception("Loyalty Error : Rollup IDs are duplicated in the input Item File with different node values or rollup_group values. Please request user to remove duplicates and re-submit")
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

    // Below RDD has layout of (rollup_id : Long, rollup_id_Group : String, refined_level_node : Array [String])

    val refined_input_rdd = lines.map(input_RollupID => {

      val level_node_value = new Array[String](max_level_count)

      for (y <- 0 to (max_level_count - 1))
        level_node_value(y) = input_RollupID._3(y)

      (input_RollupID._1, (input_RollupID._2, level_node_value))

    })

    // Logic to check if Rollup ID and Rollup ID Group are same. If same, Loyalty need not be calculated for Rollup Group

    val rollup_id_grp = refined_input_rdd.map(x => (x._1, x._2._1)).collectAsMap

    var rollup_grp_loyalty_required = false

    for (x <- rollup_id_grp if (rollup_grp_loyalty_required == false)) {
      if (((x._1.toString == x._2) || (x._2.trim() == "")) && (mask_group_loyalty == true))
        rollup_grp_loyalty_required = false
      else
        rollup_grp_loyalty_required = true
    }
    
    println("rollup_grp_loyalty_required "+rollup_grp_loyalty_required)

    val rollup_id_grp_node = refined_input_rdd.map(x => (x._1, (if (rollup_grp_loyalty_required == false) ("", x._2._2) else (x._2._1, x._2._2)))).collectAsMap

    lines.unpersist()

    val brcast_storCluster_Map = sc.broadcast(storCluster_Map)
    val brcast_cust_natl_name = sc.broadcast(cust_natl_name)

    val brcast_rollup_id_cnt = sc.broadcast(level_0_count)
    val brcast_rollup_id_grp_node = sc.broadcast(rollup_id_grp_node)

    // Read the input table containing the Sales Information
    val hiveContext = new HiveContext(sc)

    hiveContext.setConf("hive.metastore.sasl.enabled", "true")
    hiveContext.setConf("hive.server2.authentication", "KERBEROS")
    hiveContext.setConf("hive.metastore.kerberos.principal", host)
    hiveContext.setConf("hive.server2.authentication.kerberos.principal", host)
    //hiveContext.setConf(kerberos,host)
    val input_hive_bdl = hiveContext.sql("""
 SELECT
       household_id,
       store_nbr,
       visit_nbr,
       visit_date,
       coalesce(visit_time, -999999),
       rollup_id
FROM """ + bdl_schema + """.cust_scan_category_""" + assort_id +
      """ where (wm_year_wk_nbr in """ + loy_wmt_weeks + """)
 and household_id is not null
 and identified_cust_ind = 'Y'
 and returned_item_ind is NULL""")

    val input_bdl_rdd = input_hive_bdl.map(x => (x.getInt(0), x.getInt(1), x.getLong(2), x.getString(3), x.getInt(4), x.getLong(5))).
      filter(x => brcast_rollup_id_grp_node.value.contains(x._6)).
      filter(x => (all_stor_custom_natl_flag.equalsIgnoreCase("false")) || (all_stor_custom_natl_flag.equalsIgnoreCase("true") && brcast_storCluster_Map.value.contains(x._2))). // In case of custom national, require sales data only for given Stores      // Generates RDD with household_id, visit_date, visit_time as key and Rollup ID, Cluster as value
      map(x => (input_bdl_key(x._1, x._4, x._5,brcast_storCluster_Map.value.getOrElse(x._2, brcast_cust_natl_name.value)), (x._6))).
      repartitionAndSortWithinPartitions(new householdPartitioner(num_partition)).
      mapPartitions((iter) => {

        var visit_nbr_rank = -1
        var prev_household_id = -99999999
        var prev_visit_date = ""
        var prev_visit_time = -9999
        var rollup_id_set = Set[Long]()
        var prev_cluster_value = ""
        var save_visit_nbr_rank = -1
        var save_household_id = -99999999
        var save_visit_date = ""
        var save_visit_time = -9999
        var save_rollup_id_set = Set[Long]()
        var save_cluster_value = ""

        var mappartition_output = for (x <- iter) yield {
          if (prev_household_id != x._1.household_id) {
            save_household_id = prev_household_id
            save_visit_nbr_rank = visit_nbr_rank
            save_rollup_id_set = rollup_id_set
            save_cluster_value = prev_cluster_value
            visit_nbr_rank = 1
            prev_household_id = x._1.household_id
            prev_visit_date = x._1.visit_date
            prev_visit_time = x._1.visit_time
            rollup_id_set = Set[Long]()
            rollup_id_set += x._2
            prev_cluster_value = x._1.cluster_name
            (save_household_id, save_visit_nbr_rank, for (rollup <- save_rollup_id_set) yield { (rollup, brcast_rollup_id_grp_node.value(rollup)._1, brcast_rollup_id_grp_node.value(rollup)._2) }, save_cluster_value)
          } // New record for a household
          else {
            if (prev_visit_time == x._1.visit_time && prev_visit_date == x._1.visit_date && prev_cluster_value.equalsIgnoreCase(x._1.cluster_name)) {
              rollup_id_set += x._2
              (0, -1, for (rollup <- rollup_id_set) yield { (rollup, brcast_rollup_id_grp_node.value(rollup)._1, brcast_rollup_id_grp_node.value(rollup)._2) }, "") // To be filtered as only one record written for a visit of a household
            } // Same visit for a same household. 
            else {
              save_household_id = prev_household_id
              save_visit_nbr_rank = visit_nbr_rank
              save_rollup_id_set = rollup_id_set
              save_cluster_value = prev_cluster_value
              visit_nbr_rank = visit_nbr_rank + 1
              prev_household_id = x._1.household_id
              prev_visit_date = x._1.visit_date
              prev_visit_time = x._1.visit_time
              rollup_id_set = Set[Long]()
              rollup_id_set += x._2
              prev_cluster_value = x._1.cluster_name
              (save_household_id, save_visit_nbr_rank, for (rollup <- save_rollup_id_set) yield { (rollup, brcast_rollup_id_grp_node.value(rollup)._1, brcast_rollup_id_grp_node.value(rollup)._2) }, save_cluster_value)
            } // Different visit for the same household
          }
        }

        // Below to variable to capture the last record of the iteration of the Partition

        mappartition_output ++ Seq((prev_household_id, visit_nbr_rank, for (rollup <- rollup_id_set) yield { (rollup, brcast_rollup_id_grp_node.value(rollup)._1, brcast_rollup_id_grp_node.value(rollup)._2) }, prev_cluster_value))

      }).
      filter(x => x._2 != -1)

    val loyalty_intermediate_output = input_bdl_rdd.mapPartitions((iter) => {

      var prev_household_id = -9999999

      // Creates a Map with key as Cluster, Level, Node Value, Loyalty Type and value being Set of Rollup IDs or Rollup Group or Node value

      var hh_visit1_loy_map = scala.collection.mutable.Map.empty[Tuple4[String, Int, String, Int], Set[String]]
      var hh_visit2_loy_map = scala.collection.mutable.Map.empty[Tuple4[String, Int, String, Int], Set[String]]

      // Creates a Map with key as Cluster, Level, Node Value, Loyalty Type, Indicator to denote Overrall Transition or item to item transition, From Item, To Item (will be blank incase of overrall transition) and value being the count
      var loyalty_output = scala.collection.mutable.Map.empty[Tuple7[String, Int, String, Int, Int, String, String], Long]

      // var saved_output = scala.collection.mutable.Map.empty[Tuple7[String,Int,String, Int, Int, String, String], Long]

      var loy_mappartition_output = for (x <- iter) yield {

        if (prev_household_id != x._1) {

          prev_household_id = x._1

          hh_visit1_loy_map = scala.collection.mutable.Map.empty[Tuple4[String, Int, String, Int], Set[String]]
          hh_visit2_loy_map = scala.collection.mutable.Map.empty[Tuple4[String, Int, String, Int], Set[String]]

          // Iterates the Rollup ID Set with RollupID, Rollup Group and Node values corresponding to a household visit

          for (y <- x._3) {

            // Builds Map with key as Cluster, Level, Node Value and Loyalty Type for Level 0 and Node being "ALL"

            hh_visit1_loy_map += ((brcast_cust_natl_name.value, 0, level_0_node_value, 1) -> (hh_visit1_loy_map.getOrElse((brcast_cust_natl_name.value, 0, level_0_node_value, 1), Set[String]()) += y._1.toString))
            hh_visit1_loy_map += ((brcast_cust_natl_name.value, 0, level_0_node_value, 2) -> (hh_visit1_loy_map.getOrElse((brcast_cust_natl_name.value, 0, level_0_node_value, 2), Set[String]()) += y._2))

            if (clusterFileExists && x._4 != brcast_cust_natl_name.value) {
              hh_visit1_loy_map += ((x._4, 0, level_0_node_value, 1) -> (hh_visit1_loy_map.getOrElse((x._4, 0, level_0_node_value, 1), Set[String]()) += y._1.toString))
              hh_visit1_loy_map += ((x._4, 0, level_0_node_value, 2) -> (hh_visit1_loy_map.getOrElse((x._4, 0, level_0_node_value, 2), Set[String]()) += y._2))
            }

            var k = 1

            // Builds Map with key as Cluster, Level, Node Value and Loyalty Type for Node Level Loyalty and Level 3 Attribute Loyalty

            for (z <- y._3) { // Iterates the Array containing the Node values

              hh_visit1_loy_map += ((brcast_cust_natl_name.value, k, z, 1) -> (hh_visit1_loy_map.getOrElse((brcast_cust_natl_name.value, k, z, 1), Set[String]()) += y._1.toString))
              hh_visit1_loy_map += ((brcast_cust_natl_name.value, k, z, 2) -> (hh_visit1_loy_map.getOrElse((brcast_cust_natl_name.value, k, z, 2), Set[String]()) += y._2))
              hh_visit1_loy_map += ((brcast_cust_natl_name.value, k, level_0_node_value, 3) -> (hh_visit1_loy_map.getOrElse((brcast_cust_natl_name.value, k, level_0_node_value, 3), Set[String]()) += z))

              if (clusterFileExists && x._4 != brcast_cust_natl_name.value) {
                hh_visit1_loy_map += ((x._4, k, z, 1) -> (hh_visit1_loy_map.getOrElse((x._4, k, z, 1), Set[String]()) += y._1.toString))
                hh_visit1_loy_map += ((x._4, k, z, 2) -> (hh_visit1_loy_map.getOrElse((x._4, k, z, 2), Set[String]()) += y._2))
                hh_visit1_loy_map += ((x._4, k, level_0_node_value, 3) -> (hh_visit1_loy_map.getOrElse((x._4, k, level_0_node_value, 3), Set[String]()) += z))
              }

              k = k + 1
            }
          } // End of for loop iterating the rollup_id set              
        } // End of first record corresponding to a Household
        else {

          prev_household_id = x._1

          hh_visit2_loy_map = scala.collection.mutable.Map.empty[Tuple4[String, Int, String, Int], Set[String]]

          // Iterates the Rollup ID Set with RollupID, Rollup Group and Node values corresponding to a household visit

          for (y <- x._3) {

            // Builds Map with key as Cluster, Level, Node Value and Loyalty Type for Level 0 and Node being "ALL"

            hh_visit2_loy_map += ((brcast_cust_natl_name.value, 0, level_0_node_value, 1) -> (hh_visit2_loy_map.getOrElse((brcast_cust_natl_name.value, 0, level_0_node_value, 1), Set[String]()) += y._1.toString))
            hh_visit2_loy_map += ((brcast_cust_natl_name.value, 0, level_0_node_value, 2) -> (hh_visit2_loy_map.getOrElse((brcast_cust_natl_name.value, 0, level_0_node_value, 2), Set[String]()) += y._2))

            if (clusterFileExists && x._4 != brcast_cust_natl_name.value) {
              hh_visit2_loy_map += ((x._4, 0, level_0_node_value, 1) -> (hh_visit2_loy_map.getOrElse((x._4, 0, level_0_node_value, 1), Set[String]()) += y._1.toString))
              hh_visit2_loy_map += ((x._4, 0, level_0_node_value, 2) -> (hh_visit2_loy_map.getOrElse((x._4, 0, level_0_node_value, 2), Set[String]()) += y._2))
            }

            var k = 1

            // Builds Map with key as Cluster, Level, Node Value and Loyalty Type for Node Level Loyalty and Level 3 Attribute Loyalty

            for (z <- y._3) { // Iterates the Array containing the Node values

              hh_visit2_loy_map += ((brcast_cust_natl_name.value, k, z, 1) -> (hh_visit2_loy_map.getOrElse((brcast_cust_natl_name.value, k, z, 1), Set[String]()) += y._1.toString))
              hh_visit2_loy_map += ((brcast_cust_natl_name.value, k, z, 2) -> (hh_visit2_loy_map.getOrElse((brcast_cust_natl_name.value, k, z, 2), Set[String]()) += y._2))
              hh_visit2_loy_map += ((brcast_cust_natl_name.value, k, level_0_node_value, 3) -> (hh_visit2_loy_map.getOrElse((brcast_cust_natl_name.value, k, level_0_node_value, 3), Set[String]()) += z))

              if (clusterFileExists && x._4 != brcast_cust_natl_name.value) {
                hh_visit2_loy_map += ((x._4, k, z, 1) -> (hh_visit2_loy_map.getOrElse((x._4, k, z, 1), Set[String]()) += y._1.toString))
                hh_visit2_loy_map += ((x._4, k, z, 2) -> (hh_visit2_loy_map.getOrElse((x._4, k, z, 2), Set[String]()) += y._2))
                hh_visit2_loy_map += ((x._4, k, level_0_node_value, 3) -> (hh_visit2_loy_map.getOrElse((x._4, k, level_0_node_value, 3), Set[String]()) += z))
              }

              k = k + 1
            }
          } // End of for loop iterating the rollup_id set              

          for (hh_visit1_rollup <- hh_visit1_loy_map) {
            if (hh_visit2_loy_map contains hh_visit1_rollup._1) {
              for (i <- hh_visit1_rollup._2) {
                loyalty_output += ((hh_visit1_rollup._1._1, hh_visit1_rollup._1._2, hh_visit1_rollup._1._3, hh_visit1_rollup._1._4, 0, i, "") -> ((loyalty_output.getOrElse((hh_visit1_rollup._1._1, hh_visit1_rollup._1._2, hh_visit1_rollup._1._3, hh_visit1_rollup._1._4, 0, i, ""), 0l)) + 1))
                // Below if condition to ensure TPM is not generated at Rollup ID Level
                for (j <- hh_visit2_loy_map(hh_visit1_rollup._1) if ((hh_visit1_rollup._1._4 == 1) && (i == j)) || (hh_visit1_rollup._1._4 == 2) || (hh_visit1_rollup._1._4 == 3))
                  loyalty_output += ((hh_visit1_rollup._1._1, hh_visit1_rollup._1._2, hh_visit1_rollup._1._3, hh_visit1_rollup._1._4, 1, i, j) -> ((loyalty_output.getOrElse((hh_visit1_rollup._1._1, hh_visit1_rollup._1._2, hh_visit1_rollup._1._3, hh_visit1_rollup._1._4, 1, i, j), 0l)) + 1))
              }
            }
          } // End of for loop iterating the hh_visit1_loy_map

          // Logic to update the entries from hh_visit2_loy_map to hh_visit1_loy_map

          for (hh_visit2_rollup <- hh_visit2_loy_map) {
            hh_visit1_loy_map += hh_visit2_rollup
          }

          // Reset the data for visit2 map

          hh_visit2_loy_map = scala.collection.mutable.Map.empty[Tuple4[String, Int, String, Int], Set[String]]

        } // End of next visit corresponding to a Household

        val saved_output = if (loyalty_output.size > loyalty_hash_map_size) {
          /**
           * val captured_output = for (k <- loyalty_output) yield {
           * ((k._1._1, k._1._2, k._1._3, k._1._4, k._1._5, k._1._6, k._1._7), (k._2))
           * } *
           */
          val captured_output = loyalty_output
          loyalty_output = scala.collection.mutable.Map.empty[Tuple7[String, Int, String, Int, Int, String, String], Long]
          captured_output
        } else {
          val loyalty_empty_output = scala.collection.mutable.Map.empty[Tuple7[String, Int, String, Int, Int, String, String], Long]
          loyalty_empty_output += (("", 0, "", 0, 0, "", "") -> (0l))
          loyalty_empty_output
        }
        saved_output
      } // End of for Loop iterating the Map partition

      // Append the rest of the data in the Loyalty Output

      loy_mappartition_output ++ Seq(loyalty_output)

    } // End of Map partition
    ). // End of Map partition 
      filter(x => x != (("", 0, "", 0, 0, "", ""), (0l))).
      flatMap(x => x).
      reduceByKey((x, y) => (x + y)).
      map(x => ((x._1._1, x._1._2, x._1._3, x._1._4, x._1._6), (x._1._5, x._1._7, x._2)))

    val overrral_trans_loy = loyalty_intermediate_output.filter(x => x._2._1 == 0)

    val transition_loy = loyalty_intermediate_output.filter(x => x._2._1 == 1)

    val loyalty_final_join = transition_loy.join(overrral_trans_loy).
      // Key being Loyalty Type, Level Number, Node Value, Item From, Item To, Cluster and value being Transition Probability
      //  map(x => ((x._1._1, x._1._2, x._1._3, x._1._4, x._1._5, x._2._1._2),(x._2._1._3, x._2._2._3))).
      map(x => ((x._1._4, x._1._2, x._1._3, x._1._5, x._2._1._2, x._1._1), ("%.5f".format(x._2._1._3.toDouble / x._2._2._3.toDouble).toDouble))).
      persist(StorageLevel.MEMORY_ONLY)

    // Below generates the TPM File at Rollup ID Group Level and Attribute Level

    val tpm_file = loyalty_final_join.filter(x => ((x._1._1 == 2 && rollup_grp_loyalty_required == true) || x._1._1 == 3)).
      map(x => {
        // Adding 2 as key to Sort the output so that header is the first record
        (2, (assort_id + "," + project_desc + "," + job_id + "," + x._1._4 + "," + x._1._5 + "," + loyalty_type_desc(x._1._1 - 1) + "," + x._1._2 + "," + x._1._3 + "," + x._1._6 + "," + x._2))
      })

    var header_tpm = "Project ID,Project Name,Job ID,Item From,Item To,Rollup Level,Level Nbr,Node,Cluster,Prob"
    // Adding 1 as key to Sort the output so that header is the first record
    var header_key_tpm = (1, header_tpm)

    //Add the header to the final output
    var tpm_final = sc.parallelize(Seq(header_key_tpm)).union(tpm_file).coalesce(1, false).sortByKey(true, 1).
      mapPartitions(iter => { iter.map(x => x._2) }, true)
    var header = "project_id string,project_name string,job_id string,item_from string,item_to string,rollup_level string,level_no smallint,node string,cluster string,prob double"

    tpm_final.saveAsTextFile(LOYALTY_TPM_OUTPUT_PATH)

    var db_name_tbl_name = loyalty_schema + ".loyalty_revised_cdt_full_tran_prob_alg_" + ASSORT_ID + "_" + ASSORT_CAP_ID

    hiveContext.sql("""DROP TABLE IF EXISTS """ + db_name_tbl_name + """""")
    hiveContext.sql("""create external table """ + db_name_tbl_name + """ (""" + header + """) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' 
        LINES TERMINATED BY '\n' STORED AS TEXTFILE LOCATION '""" + LOYALTY_TPM_OUTPUT_PATH + """' TBLPROPERTIES('skip.header.line.count'='1') """)

    //tpm_file.saveAsTextFile(LOYALTY_TPM_OUTPUT_PATH)

    // Key being Loyalty Type, Level Number, Node Value, Cluster, Item From and value being Transition Probability 
    val loyalty_generation = loyalty_final_join.filter(x => x._1._4 == x._1._5).
      map(x => ((x._1._1, x._1._2, x._1._3, x._1._6, x._1._4), (x._2))).
      persist(StorageLevel.MEMORY_ONLY)

    loyalty_final_join.unpersist()

    // Key being Level Number, Node Value, Cluster, Node and value being Transition Probability 
    val attribute_loyalty = loyalty_generation.filter(x => x._1._1 == 3).
      map(x => ((x._1._2, x._1._3, x._1._4, x._1._5), (x._2))).
      collectAsMap

    // Build the RollupID, Cluster combination for "NATIONAL" cluster for all given input items                                            
    // Key is Level Number, Node, Cluster, Rollup ID and value is score defaulted to zero                                            
    var input_rollup_id_list = scala.collection.mutable.Map.empty[(Int, String, String, String), Double]

    for (x <- rollup_id_grp_node)
      for (y <- 0 to storeClustArr.size)
        for (z <- 0 to max_level_count) {
          input_rollup_id_list += (((z, (if (z == 0) level_0_node_value else x._2._2(z - 1)), (if (y == 0) cust_natl_name else storeClustArr(y - 1)), x._1.toString), 0d))
        }

    val input_rollup_id_list_rdd = sc.parallelize(input_rollup_id_list.toSeq)

    // Empty the map to save space 

    input_rollup_id_list = scala.collection.mutable.Map.empty[(Int, String, String, String), Double]

    val rollupid_loyalty_tran = loyalty_generation.filter(x => x._1._1 == 1).
      // Key being Level Number, Node Value, Cluster, Rollup_ID and value being Rollup ID Loyalty Score
      map(x => ((x._1._2, x._1._3, x._1._4, x._1._5), x._2))

    // Below logic ensures that loyalty score is attached for all possible combination of level number, node value and cluster for every Rollup ID in the input file                                          

    val rollupid_loyalty_temp = input_rollup_id_list_rdd.leftOuterJoin(rollupid_loyalty_tran).
      // Key being Level Number, Node Value, Cluster, Rollup_ID and value being Rollup ID Loyalty Score
      map(x => ((x._1), (x._2._2 match { case Some(y: Double) => y case None => 0d })))

    // Key being Level Number, Node Value, Cluster, Rollup Group and value being Rollup_ID and Rollup ID Loyalty Score                                                      

    val rollupid_loyalty = rollupid_loyalty_temp.map(x => ((x._1._1, x._1._2, x._1._3, (brcast_rollup_id_grp_node.value(x._1._4.toLong))._1), (x._1._4, x._2)))

    val rollupid_grp_loyalty = loyalty_generation.filter(x => x._1._1 == 2).
      // Key being Level Number, Node Value, Cluster, Rollup Group and value being Rollup Group Loyalty Score
      map(x => ((x._1._2, x._1._3, x._1._4, x._1._5), (x._2)))

    // Build a key with Rollup ID, Rollup_Grp, Cluster and value being level_number, node_value, rollup_id_loyalty_score, rollup_group_loyalty_score, nodes mapped to rollup_id, attribute loyalty corresponding to each node and transaction indicator                                              

    val rollup_id_grp_loyalty = rollupid_loyalty.leftOuterJoin(rollupid_grp_loyalty)
      .map(x => ((x._2._1._1, x._1._4, x._1._3), (x._1._1, x._1._2, x._2._1._2, x._2._2 match { case Some(y: Double) => y case None => 0d })))

    type input_Collector = (Int, String, Double, Double)

    type output_Collector = (scala.collection.mutable.Map[Tuple2[Int, String], (Double, Double)])

    def add_metrics(output_aggregate: output_Collector, input_aggregate: input_Collector): output_Collector = {

      val (level_no, node_value, rollup_id_loy_score, rollup_grp_loy_score) = input_aggregate

      output_aggregate += ((level_no, node_value) -> (rollup_id_loy_score, rollup_grp_loy_score))

      return (output_aggregate)
    }

    val createCombiner = (combiner_aggregate: input_Collector) => {
      val collector_list: output_Collector = (scala.collection.mutable.Map.empty[Tuple2[Int, String], (Double, Double)])
      add_metrics(collector_list, combiner_aggregate)
    }

    val mergeValue = (input_aggregate: output_Collector, merge_aggregate: input_Collector) => {
      add_metrics(input_aggregate, merge_aggregate)
    }

    val mergeCombiners = (collector1: output_Collector, collector2: output_Collector) => {
      (collector1 ++ collector2)
    }

    // Build a key with Rollup ID, Rollup_Grp, Cluster and Value being Mutable Map with key as level number and node and value being Rollup ID Score and Rollup ID Group Score

    val rollup_id_grp_loyalty_merge = rollup_id_grp_loyalty.combineByKey(createCombiner, mergeValue, mergeCombiners)

    val brcast_attribute_loyalty = sc.broadcast(attribute_loyalty)

    val rollup_id_grp_node_loyalty = rollup_id_grp_loyalty_merge.map(x => {

      val rollup_id_node_list = (brcast_rollup_id_grp_node.value(x._1._1.toLong))._2

      val rollup_id_node_list_w_level0 = new Array[String](max_level_count + 1)

      for (k <- 0 to max_level_count) {
        if (k == 0)
          rollup_id_node_list_w_level0(k) = level_0_node_value
        else
          rollup_id_node_list_w_level0(k) = rollup_id_node_list(k - 1)
      }

      val attribute_loyalty_score = new Array[Double](max_level_count + 1)
      for (k <- 0 to max_level_count) {
        if (k == 0)
          attribute_loyalty_score(k) = 1
        else
          attribute_loyalty_score(k) = brcast_attribute_loyalty.value.getOrElse((k, level_0_node_value, x._1._3, rollup_id_node_list_w_level0(k)), 0)
      }

      val rollup_id_loyalty_score = new Array[Double](max_level_count + 1)
      val rollup_grp_loyalty_score = new Array[Double](max_level_count + 1)

      for (k <- 0 to max_level_count) {
        val score = x._2.getOrElse((k, rollup_id_node_list_w_level0(k)), (0d, 0d))
        rollup_id_loyalty_score(k) = score._1
        rollup_grp_loyalty_score(k) = score._2
      }

      // Build a key with Rollup ID, Rollup_grp, Cluster and value being rollup_id_Score, rollup_grp_score and attribute_score   

      ((x._1._1, x._1._2, x._1._3), (rollup_id_node_list_w_level0, rollup_id_loyalty_score, rollup_grp_loyalty_score, attribute_loyalty_score))

    })

    val brcast_rollupid_desc_map = sc.broadcast(rollupid_desc_map)

    val loyalty_final_output = rollup_id_grp_node_loyalty.coalesce(1, true).sortByKey(true, 1).
      map(x => {

        var level_node_string = ""

        for (k <- 0 to max_level_count) {
          level_node_string = level_node_string + "," + x._2._1(k) + "," + x._2._2(k) + "," + (if (rollup_grp_loyalty_required == true) x._2._3(k) else default_grp_loy_label) + "," + x._2._4(k)
        }

        val rollup_desc_mod_upc = brcast_rollupid_desc_map.value.getOrElse((x._1._1.toLong), (default_rollup_desc, x._1._1))
        // Adding 2 as key to Sort the output so that header is the first record
        (2, (assort_id + "," + project_desc + "," + x._1._1 + "," + rollup_id_grp.getOrElse(x._1._1.toLong, "") + "," + rollup_desc_mod_upc._1 + "," + rollup_desc_mod_upc._2 + "," + x._1._3 + level_node_string))

      })

    //loyalty_final_output.saveAsTextFile(loyalty_output_path)
    header = "Project ID,Project Name,Rollup ID,Rollup Group ID,Rollup Description,Mod UPC,Cluster"
    var level = "Level "
    var node = " Node"
    var item_loyalty = " Item Loyalty"
    var group_loyalty = " Group Loyalty"
    var attr_loyalty = " Attribute Loyalty"

    for (i <- 0 to max_level_count) {
      header += "," + level + i + node + "," + level + i + item_loyalty + "," + level + i + group_loyalty + "," + level + i + attr_loyalty
    }

    // Adding 1 as key to Sort the output so that header is the first record
    var header_key = (1, header)

    val header_rdd = sc.parallelize(Seq(header_key))
    //Add the header to the final output
    var loyalty_final = header_rdd.union(loyalty_final_output).coalesce(1, false).sortByKey(true, 1).
      mapPartitions(iter => { iter.map(x => x._2) }, true)

    loyalty_final.saveAsTextFile(loyalty_output_path)

    header = "project_id string,project_name String,rollup_id string,rollup_group_id string,rollup_description string,mod_upc string,cluster string"
    level = "level_"
    node = "_node"
    item_loyalty = "_item_loyalty"
    group_loyalty = "_group_loyalty"
    attr_loyalty = "_attribute_loyalty"

    for (i <- 0 to max_level_count) {
      header += "," + level + i + node + " string," + level + i + item_loyalty + " string," + level + i + group_loyalty +
        " string," + level + i + attr_loyalty + " string"
    }

    db_name_tbl_name = loyalty_schema + ".loyalty_multi_level_final_" + ASSORT_ID + "_" + ASSORT_CAP_ID
    hiveContext.sql("""DROP TABLE IF EXISTS """ + db_name_tbl_name + """""")
    hiveContext.sql("""create external table """ + db_name_tbl_name + """ (""" + header + """) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' 
        LINES TERMINATED BY '\n' STORED AS TEXTFILE LOCATION '""" + loyalty_output_path + """' TBLPROPERTIES('skip.header.line.count'='1') """)

    //File upload in Oracle
    updateArray = Array(update_mode, ORACLE_SCHEMA, ORACLE_UPDATE_TABLE, ASSORT_CAP_ID, ASSORT_ID, CAP_ID, CAPABILITY_STATUS_DONE,
      CAPABILITY_STATUS_MSG_TXT_DONE, create_userid, last_change_userid, url, user.toString(), password.toString(), driver.toString())

    var insert_mode = "INSERT"
    var updateArray_Insert = Array(insert_mode, ORACLE_SCHEMA, BLOB_LOOKUP_TABLE, ASSORT_CAP_ID, LOY_MET_OP_FILE_TYPE_CD, loyalty_output_path + "/part-00000", create_userid, last_change_userid, url, user.toString(), password.toString(), driver.toString())

    if (bool) {
      oracleAction = BlobFacade.doOracleBlob(updateArray);
      oracleAction = BlobFacade.doOracleBlob(updateArray_Insert)
      println(oracleAction)
      // Remove touch file
      oraTransact.doTouchfileDelete(TOUCH_FILE_PATH)
    }

  }
}
